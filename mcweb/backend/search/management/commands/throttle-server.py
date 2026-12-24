"""
Management command to run a server for query execution time based
throttling.  Goal is to ensure that each user doesn't get more than
their "fair share" of ES cluster time.  It does NOT implement classes
(groups of users with priority) or redistribution of unused "windfall"
time (you can't pick uneaten food off of someone else's plate).

    "this redistribution of wealth is trickier than I thought"
        - Dennis Moore (Monty Python sketch)

Consider this temporary?  It could no doubt be done using Redis using
lua scripting, but this was written as a quick test that didn't
require learning a new language!!

Also implements checks for concurrent requests, since it ALSO requires
mutual exclusion!

Runs as an async TCP server to be able to handle all requests in a
single process to ensure exclusive access to shared data without
locking or risk of deadlock on error (async tasks run in one process
and only surrender the CPU when they "await").

It's a raw TCP server with two newline terminated commands.  The
general format is a four-capitol-letter command, a space, and
arguments, and positive or negative responses indicated by '+' and
'-'.  (Inspired by the RFC913 "Simple File Transfer Protocol" and
RFC937 "Post Office Protocol")

A connection (and async task) is created for EACH search API request,
and used only once (the connection should be closed when the query
completes or is otherwise terminated).

CHCK json_object

  Takes a JSON representation of a "CheckReq" object:

  uid: string that identifies a user (could be User.id or User.email)
  ep: which API endpoint the request is for
  session: bool, True if connection had Session authentication

  CHCK responses start with '+' (positive response: OK to go ahead, send
  TIME when done), or '-' (negative response: not OK to service request,
  normally this will be '-WAIT SEC' where SEC is the number of seconds
  until the request can be serviced (can be put in HTTP 429 Response
  header).  A temporary estimate (based on recent requests) is applied
  against the user's quota.  "-BUSY" may be sent if the user is
  attempting parallel requests.

TIME ms

  Takes an integer number of milliseconds to apply against the user's
  balance

After a CHCK negative response or after a TIME request the server
closes the connection.  The server depends on the connection being
used for one CHCK/TIME pair, and that premature loss of the connection
can be used to mark the request as no longer active, to avoid blocking
requests (as attempts at "parallel" execution)
"""

import asyncio
import contextlib
import json
import logging
import math
import time
from dataclasses import dataclass, field
from typing import NamedTuple, TypeAlias

# PyPI:
import constance
from django.core.management.base import BaseCommand
from pydantic import BaseModel, ValidationError

# mcweb/
from settings import THROTTLE_SERVER_ADDR, PROVIDERS_TIMEOUT
logger = logging.getLogger(__name__)

DEBUG_USERS = False

INITIAL_SHARE_SEC = 10     # seconds of fair share for new API users
INITIAL_AVERAGE_MS = 2000    # is value ever used (when .new set)????

# this determines lockout time due to bad simultaneous request accounting
# must not be smaller than PROVIDERS_TIMEOUT:
IDLE_USER_TIMEOUT_SEC = PROVIDERS_TIMEOUT

IDLE_USER_CHECK_SEC = 60        # check for idle users once a minute

# don't allow balance larger than longest possible query:
MAX_BALANCE_MS = PROVIDERS_TIMEOUT * 1000

# Shift for exponential average.  An AVG_SHIFT of three means that
# each new time will replace 1/8th of the existing average.  Average
# is kept shifted LEFT (up) by AVG_SHIFT for better granularity using
# integer math.
AVG_SHIFT = 3

# Shift for exponentially weighted smoothed mean difference
# (measurement of variance of average)
SMD_SHIFT = 2

MAX_PARALLEL_TOKEN = 2          # max parallel requests for token auth

SockAddr: TypeAlias = tuple[str, int] | str

# endpoint names (URL element after /api/search/) that UI issues
# parallel requests for (issues "count-over-time" separately first)
# [count-over-time, total-count, languages, sources could all be
# returned by a single "overview" endpoint]
UI_PARALLEL = set([
    "total-count",
    "sample",
    "languages",
    "sources",
    "words",
])

class PrefixAdapter(logging.LoggerAdapter):
    """
    pseudo-logger that appends a prefix to the message.
    Instantiated by prefix_logger function.
    """

    def process(self, msg, kwargs):
        return f"{self.extra['prefix']} {msg}", kwargs

def prefix_logger(logger: logging.Logger | PrefixAdapter, prefix: str) -> PrefixAdapter:
    return PrefixAdapter(logger, {"prefix": prefix})

# XXX move to common file for use by client code as well??
class CheckReq(BaseModel):  # CHCK request JSON data
    uid: str              # user id: arbitrary (user.id or user.email)
    ep: str               # search endpoint name (from URL)
    session: bool         # session vs token auth

class TimeRet(NamedTuple):
    avail: int
    wait: int

@dataclass                      # gives default init/repr
class User:
    """
    encapsulate all policy and operations on per-user state
    """
    id: str
    used_at: float
    last_credit: float    # now at last addition to balance

    # User's balance of accumulated request time credit, accumulated
    # at a rate of "fair_share" ms per second since `last_credit` time.
    # "Deficit Round Robin" calls this "Defecit Count"
    balance_ms: int = 0

    shifted_avg: int = 0    # exp avg ms of actual times << AVG_SHIFT
    shifted_smd: int = 0    # smoothed mean difference << SMD_SHIFT

    # active requests by endpoint for session authenticated requests:
    session_active_eps: set[str] = field(default_factory=set)
    # active requests for token authenticated requests:
    token_active: int = 0

    # Have sent a first query to ES, but have not yet seen a response;
    new: bool = True

    def limit_balance(self, ms: int) -> int:
        """
        prevent massive balances from sporadic querying on the theory that
        past idle cycles can't be saved, and we can only divide up
        time that has yet to pass.

        a balance of est_ms() is always enough so that the next query
        will be accepted and run without delay.  Allowing two, for
        web-ui.
        """
        return min(ms, 2 * self.est_ms())

    def handle_time(self, loguser: PrefixAdapter, est_ms: int, ms: int, req: CheckReq, share: float) -> TimeRet:
        """
        Here with actual query duration; update averages, returns seconds
        user needs to wait before a new request will be serviced for
        inclusion in an HTTP header.
        """
        now = time.monotonic()
        self.used_at = now
        if self.new:
            # first response for new user:
            self.shifted_avg = ms << AVG_SHIFT
            self.shifted_smd = (ms//2) << SMD_SHIFT # RFC6298
            self.new = False
        else:
            # exponential average [beta = 1 - alpha]:
            # newavg = new*alpha + oldavg*beta
            #   = new*alpha + oldavg*(1-alpha)
            #   = new*alpha + oldavg - oldavg*alpha
            #   = oldavg + (new - oldavg) * alpha
            #
            # avg is kept shifted up by AVG_SHIFT
            # (ie; divided by alpha)
            delta = ms - (self.shifted_avg >> AVG_SHIFT)
            self.shifted_avg += delta
            if self.shifted_avg <= 0:
                self.shifted_avg = 1

            # keep smoothed mean difference for variance of the
            # average for calculation of estimates;
            self.shifted_smd += abs(delta) - (self.shifted_smd >> SMD_SHIFT)
            if self.shifted_smd <= 0:
                self.shifted_smd = 1

            #print("new avg", (self.shifted_avg >> AVG_SHIFT), "new smd", (self.shifted_smd >> SMD_SHIFT))

            # adjust balance for actual time; allow negative balance
            # (actual time larger than estimate)
            self.balance_ms = self.limit_balance(self.balance_ms + est_ms - ms)

        est_ms = self.est_ms()
        balance = orig_balance = self.pending_balance_ms(now, share, est_ms)
        if balance > 0 and balance >= est_ms:
            # here with enough balance to send at least one:
            avail = int(balance / est_ms)  # not rounded up!

            # balance remaining after sending avail:
            remaining_balance = balance - avail*est_ms
        else:
            # here with est_ms > balance; need to wait
            avail = 0

            remaining_balance = balance

        # see https://github.com/Olaverse-Labs/smartratelimit/discussions/10

        # time in ms before more can be sent:
        refill_ms = est_ms - remaining_balance

        # divide user share among number of clients active at this moment:
        active = max(1, self.token_active + len(self.session_active_eps))
        share /= active

        # get time to wait after sending avail requests:
        wait = max(1, int(refill_ms / share + 0.5))  # seconds
        loguser.debug("obal %d est %d rem_bal %d refill_ms %d active %d share %.1f wait %d",
                     orig_balance, est_ms, remaining_balance, refill_ms, active, share, wait)

        ret = TimeRet(avail=avail, wait=wait)
        loguser.debug("handle_time %d %r", ms, ret)
        return ret

    def allow_parallel(self, req: CheckReq) -> bool:
        if req.session:         # session auth
            if req.ep in UI_PARALLEL: # ep allowed in parallel
                # no outstanding request for this endpoint,
                # and all outstanding requests are allowed in parallel
                return (req.ep not in self.session_active_eps and
                        self.session_active_eps <= UI_PARALLEL)
            else:
                # endpoint not allowed in parallel
                return len(self.session_active_eps) == 0
        else:
            # here before new request included as active

            # if first response not yet seen (don't have a real est
            # request time), refuse additional requests.
            if self.token_active and self.new:
                return False

            return self.token_active < MAX_PARALLEL_TOKEN

    def add_active(self, req: CheckReq) -> None:
        if req.session:
            self.session_active_eps.add(req.ep)
        else:
            self.token_active += 1

    def clear_active(self, req: CheckReq) -> None:
        if req.session:
            self.session_active_eps.discard(req.ep)
        else:
            if self.token_active > 0:
                self.token_active -= 1

    def pending_balance_ms(self, now: float, ms_per_sec: float, est: int) -> int:
        """
        return the user's new effective balance, including credit for time
        since last payday (does not update User).
        """
        since = now - self.last_credit
        credit = int(ms_per_sec * since + 0.5)
        return self.limit_balance(self.balance_ms + credit)

    def est_ms(self) -> int:
        """
        return estimate of next request duration adding 4x the smoothed
        mean difference (variance) to the smoothed average.

        This is the algorithm implemented in Berkeley UNIX in 1988
        by Van Jacobson for TCP retransmission timeout calculation.
        https://dl.acm.org/doi/10.1145/52325.52356
        """
        if self.new:
            logger.debug("est_ms on new user")

        avg = self.shifted_avg >> AVG_SHIFT
        smd = self.shifted_smd >> SMD_SHIFT
        est = avg + max(4*smd, 1)
        #print("avg", avg, "smd", smd, "est", est)
        return est

    def active(self, now: float) -> bool:
        """
        return True if user was recently active,
        for fair_share calculation.
        """
        if self.new:
            return True
        if self.session_active_eps or self.token_active:
            return True
        max_idle_sec = max(self.est_ms() / 1000, 60)
        age = now - self.used_at
        #print("age", age, "max_idle", max_idle_sec)
        return age <= max_idle_sec

class CheckRet(NamedTuple):
    user: User
    est: int

class ThrottleServer:
    def __init__(self, fake_users: int = 0) -> None:
        self.users: dict[str, User] = {}
        self.fake_users = fake_users
        self.id = 0
        self.now = 0.0

    def handle_check(self,
                     loguser: PrefixAdapter,
                     writer: asyncio.StreamWriter,
                     req: CheckReq) -> CheckRet | None:
        """
        handle CHCK command
        """
        self.now = time.monotonic()
        ep = req.ep
        session = req.session

        user = self.users.get(req.uid, None)
        if not user:            # new user
            self.users[req.uid] = user = User(id=req.uid, used_at=self.now, last_credit=self.now)
            fair_share_ms = self.fair_share_ms() # after user created!!
            # set initial balance and request average to allow one request
            # to be sent immediately
            user.balance_ms = int(fair_share_ms * INITIAL_SHARE_SEC + 0.5)
            est = user.balance_ms - 1
            # will be replaced on first response because "new" is set,
            # but will be used for est WAIT response (below) until
            # response comes in.
            user.shifted_avg = INITIAL_AVERAGE_MS << AVG_SHIFT
        else:
            user.used_at = self.now      # keep alive
            fair_share_ms = self.fair_share_ms()

        est_ms = user.est_ms()
        if not user.allow_parallel(req):
            if user.new:
                # here with a disallowed parallel request from a user
                # whose first request has not completed.  avoid
                # returning low fixed initial estimate.
                delay = 60
            else:
                delay = max(int(est_ms / 1000 + 0.5), 1) # seconds
            writer.write(f"-WAIT {delay}\n".encode())
            if DEBUG_USERS:
                loguser.info("%r WAIT %d (parallel)", user, delay)
            else:
                loguser.info("WAIT %d (parallel)", delay)
            return None

        # generate new credit based on CURRENT fair share and last
        # pay day (don't update balance unless request allowed to proceed).
        new_balance = user.pending_balance_ms(self.now, fair_share_ms, est_ms)
        loguser.info("est_ms %d new_bal %d", est_ms, new_balance)

        # if new balance insufficient, estimate when (at current rate)
        # the user will have a large enough balance:
        if est_ms > new_balance:
            wait_ms = est_ms - new_balance
            delay = max(int(wait_ms / fair_share_ms + 0.5), 1) # seconds
            writer.write(f"-WAIT {delay}\n".encode())
            loguser.info("WAIT %d", delay)
            return None

        user.balance_ms = new_balance

        if DEBUG_USERS:
            loguser.debug("%r", user)

        assert est_ms <= user.balance_ms
        user.last_credit = self.now

        # subtract from balance now, in case parallel requests allowed
        user.balance_ms -= est_ms
        assert user.balance_ms >= 0
        if user.balance_ms > MAX_BALANCE_MS:
            user.balance_ms = MAX_BALANCE_MS

        user.add_active(req)

        writer.write(b"+OK\n")      # give affirmative response
        loguser.info("OK")

        return CheckRet(user=user, est=est_ms)

    def expire_users(self, max_age: int) -> None:
        """
        here once a period from background task
        """
        expired = []
        self.now = time.monotonic()
        oldest = self.now - max_age  # oldest used at to keep

        for uid, user in self.users.items():
            if not user.active(self.now) and user.used_at < oldest:
                expired.append(uid) # can't delete while iterating!
        for uid in expired:
            logger.info("expiring %s", uid)
            self.users.pop(uid)

    def fair_share_ms(self) -> float:
        """
        Return the rate at which users accumulate balance
        in milliseconds per second.

        COULD give users weights, sum weights of active users, and get
        user share by multiplying by my_share then dividing by
        active_user_shares??
        """
        nusers = self.fake_users
        self.now = time.monotonic()
        for user in self.users.values():
            if user.active(self.now):
                nusers += 1
        if nusers == 0:
            nusers = 1

        # get ms/second/user
        ms = constance.config.THROTTLE_SERVER_MULTIPLIER * 1000 / nusers

        logger.info("%d users, fair share = %.1f ms/sec/user", nusers, ms)
        return ms

    async def handler(self,
                      reader: asyncio.StreamReader,
                      writer: asyncio.StreamWriter) -> None:
        """
        Run as task for each new connections
        """
        addr = writer.get_extra_info("peername")
        if not addr:           # unix domain sockets client end not bound
            addr = str(self.id)
            self.id += 1

        logaddr = prefix_logger(logger, addr)

        logaddr.debug("new connection")
        normal_close = True
        try:
            # XXX maybe create entry in a self.conns dict indexed by addr
            # (of Connection objects? move command handling?? pop in "finally")
            #   for dump by a (CONN?) command?
            normal_close = await self.handle_request(logaddr, reader, writer)
        except:
            logaddr.exception("handle_request")
            normal_close = False
        finally:
            if normal_close:
                logaddr.debug("closing")
                with contextlib.suppress(BrokenPipeError):
                    writer.close()
            else:
                logaddr.warning("aborting")
                with contextlib.suppress(BrokenPipeError):
                    # ReSeT the connection, discard data
                    writer.transport.abort()
            try:
                await writer.wait_closed()
            except BrokenPipeError: # suppress not working???
                pass
            logaddr.info("closed")

    async def handle_request(self,
                             logaddr: PrefixAdapter,
                             reader: asyncio.StreamReader,
                             writer: asyncio.StreamWriter) -> bool:
        """
        handle the protocol;
        all policy and bookkeeping in User class.

        Return True to perform normal connection close
        (if an error message is returned)
        """

        cmd = await reader.readline()
        if not cmd:
            logaddr.warning("EOF waiting for CHCK")
            return False

        cmd_str = cmd.strip().decode()
        logaddr.debug("cmd: %s", cmd_str)

        if cmd_str.startswith("FAKE"):
            try:
                # set fake user count for test/debug
                # clears by default
                self.fake_users = int(cmd_str[5:] or "0")
                writer.write(b"+OK\n")
            except ValueError:
                writer.write(b"-HUH?\n")
            return True         # send response

        if cmd_str.startswith("DUMP"):
            for u in self.users.values():
                writer.write(f"{u!r}\n".encode())
            return True

        if not cmd_str.startswith("CHCK "):
            logaddr.error("expected CHCK got %s", cmd_str)
            writer.write(b"-HUH?\n")
            return True         # normal close to let error thru

        try:
            req = CheckReq.model_validate(json.loads(cmd_str[5:]))
        except (ValidationError, ValueError) as e:
            logaddr.error("bad CHCK got %r", e)
            writer.write(f"-ERR {e!r}\n".encode())
            return True         # normal close to let error thru

        loguser = prefix_logger(logaddr, req.uid)
        ck = self.handle_check(loguser, writer, req)
        if ck is None:
            return True

        try:
            # wait for TIME command
            cmd = await reader.readline()
            if not cmd:
                # here only if API closed before getting a response from ES
                # (caught an exception?)
                loguser.warning("EOF waiting for TIME")
                return False

            cmd_str = cmd.decode().strip()
            if not cmd_str.startswith("TIME "):
                loguser.error("expecting TIME got: %s", cmd_str)
                writer.write(b"-HUH?\n")
                return True

            loguser.debug("%s %r", cmd_str, ck.user)

            ms_str = cmd_str[5:]
            if not ms_str.isdigit():
                loguser.error("Bad TIME: %s", ms_str)
                writer.write(b"-MS??\n")
                return True

            ms = int(cmd_str[5:])
            # get delay for next request, to include in response headers
            hret = ck.user.handle_time(loguser, ck.est, ms, req, self.fair_share_ms())
            if hret.avail > 0:
                # give affirmative response with number requests that
                # can currently be sent:
                writer.write(f"+NEXT {hret.avail} {hret.wait}\n".encode())
            else:
                writer.write(f"-WAIT {hret.wait}\n".encode())
            if DEBUG_USERS:
                loguser.debug("AFTER %r hret %r", ck.user, hret)
            else:
                loguser.debug("AFTER hret %r", hret)
            return True             # normal close
        except ConnectionResetError:
            loguser.warning("connection reset")
            return False
        finally:
            ck.user.clear_active(req)
            if DEBUG_USERS:
                loguser.debug("finally %r", ck.user)

    async def expire_users_task(self, max_age: int, period: int) -> None:
        """
        background task to expire idle users
        """
        while True:
            self.expire_users(max_age)
            await asyncio.sleep(period)

    async def listener(self, addr: SockAddr) -> None:
        """
        top-level task; called via asyncio.run
        """

        # first, in case it fails:
        if isinstance(addr, str):
            server = await asyncio.start_unix_server(self.handler, addr)
            logger.info("Listening at %r", addr)
        else:
            assert isinstance(addr, tuple) and len(addr) == 2
            # maybe pass reuse_port=True for faster restart?
            server = await asyncio.start_server(self.handler, "0.0.0.0", addr[1])
            bound = server.sockets[0].getsockname()
            logger.info("Listening on %r", bound)

        # launch task to expire users, update fair share
        asyncio.create_task(
            self.expire_users_task(IDLE_USER_TIMEOUT_SEC, IDLE_USER_CHECK_SEC)
        )

        # Run connection server; will cleanup if interrupted:
        async with server:
            await server.serve_forever()

class Command(BaseCommand):
    help = 'Run exec-throttle server'

    def add_arguments(self, parser):
        default_fake_users = 0
        parser.add_argument("--fake-users", type=int, default=default_fake_users,
                            help=f"Number of fake users for testing (default: {default_fake_users})")

    def handle(self, *args, **options):
        tserver = ThrottleServer(options["fake_users"])
        asyncio.run(tserver.listener(THROTTLE_SERVER_ADDR))
