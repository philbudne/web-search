# XXX add MULT / DUMP commands
# XXX return delay before next request would be accepted on success
#     (to include in a header for api-client to look at/for)?

"""
Management command to run a server for query execution time based
throttling.  Goal is to ensure that each user doesn't get more than
their "fair share" of ES cluster time.  It does NOT implement classes
(groups of users with priority) or redistribution of unused "windfall"
time.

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
import json
import math
import time
from dataclasses import dataclass, field
from functools import partial
from statistics import stdev
from typing import NamedTuple, TypeAlias, TypedDict

# PyPI:
from django.core.management.base import BaseCommand
from pydantic import BaseModel, ValidationError

# mcweb/
from settings import THROTTLE_SERVER_ADDR, THROTTLE_SERVER_SEC, PROVIDERS_TIMEOUT

INITIAL_BALANCE_SEC = 60        # seconds of fair share to give new users

# this determines lockout time due to bad simultaneous request accounting:
IDLE_USER_TIMEOUT_SEC = PROVIDERS_TIMEOUT
IDLE_USER_CHECK_SEC = 60        # check for idle users once a minute

# don't allow balance larger than longest possible query:
MAX_BALANCE_MS = PROVIDERS_TIMEOUT * 1000

# Shift for exponential average.  An AVG_SHIFT of two means that each
# new time will replace 1/4th of the existing average.  Average is
# kept shifted LEFT (up) by AVG_SHIFT for better granularity using
# integer math.
AVG_SHIFT = 2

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

class CheckReq(BaseModel):  # CHCK request JSON data
    uid: str              # user id: arbitrary (user.id or user.email)
    ep: str               # search endpoint name (from URL)
    session: bool         # session vs token auth

@dataclass                      # gives default init/repr
class User:
    """
    encapsulate all policy and operations on per-user state
    """
    id: str
    used_at: float = 0.0
    last_credit: float = 0.0
    avg: int = 0          # exp avg of actual times
    balance_ms: int = 0   # Deficit Round Robin calls this "Defecit Count"
    # active requests by endpoint for session authenticated requests:
    session_active_eps: set[str] = field(default_factory=set)
    # active requests for token authenticated requests:
    token_active: int = 0
    new: bool = True

    def handle_time(self, est: int, ms: int, req: CheckReq) -> None:
        self.used_at = time.monotonic()
        if self.new:
            self.avg = ms << AVG_SHIFT
            self.new = False
        else:
            # exponential average [beta = 1 - alpha]:
            # newavg = new*alpha + old*beta 
            #   = new*alpha + old*(1-alpha)
            #   = new*alpha + old - old*alpha
            #   = old + (new - old) * alpha

            # avg is kept shifted up by AVG_SHIFT (ie; divided by
            # alpha) so no need for shift here.
            self.avg += (ms - self.avg)

        # adjust balance for actual time:
        self.balance_ms += ms - est
        if self.balance_ms < 0:
            # XXX maybe allow negative balance;
            # If first query was more than initial allocation,
            # let users be in debt??
            self.balance_ms = 0
        elif self.balance_ms > MAX_BALANCE_MS:
            self.balance_ms = MAX_BALANCE_MS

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
            return self.token_active == 0 # one at a time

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

class CheckRet(NamedTuple):
    user: User
    est: int

class ThrottleServer:
    def __init__(self, query_sec_per_second: float) -> None:
        self.users: dict[str, User] = {}
        self.query_sec_per_second = query_sec_per_second

    def handle_check(self,
                     addr: SockAddr,
                     writer: asyncio.StreamWriter,
                     req: CheckReq) -> CheckRet | None:
        now = time.monotonic()
        ep = req.ep
        session = req.session

        user = self.users.get(req.uid, None)
        ms_per_sec = self.fair_share_ms()
        if not user:
            self.users[req.uid] = user = User(id=req.uid)
            # set initial balance and request average to allow one request
            # to be sent immediately
            user.balance_ms = round(ms_per_sec * INITIAL_BALANCE_SEC)
            est = user.balance_ms - 1
            # will be replaced on first response because "new" is set:
            user.avg = est << AVG_SHIFT
        else:
            est = user.avg >> AVG_SHIFT
            if not user.allow_parallel(req):
                # XXX could make estimate of when last request might finish
                delay = max(est // 1000, 1)
                writer.write(f"-WAIT {delay}\n".encode())
                print(time.monotonic(), f"{addr} {req.uid} wait {delay} (parallel)")
                return None

            # generate new credit based on CURRENT fair share
            # and last pay day.
            since = now - user.last_credit
            new_balance = user.balance_ms + int(ms_per_sec * since)

            # if new balance insufficient, estimate when (at current)
            # rate the user will have a large enough balance:
            if est > new_balance:
                wait_ms = est - new_balance
                delay = round(wait_ms / ms_per_sec)
                writer.write(f"-WAIT {delay}\n".encode())
                print(time.monotonic(), f"{addr} {req.uid} wait {delay}")
                return None

            user.balance_ms = new_balance

        print(time.monotonic(), f"{addr} {user!r}")

        assert est <= user.balance_ms
        user.last_credit = now

        # only updated if request allowed.  forces faster
        # expiration if jammed due to bad "active" bookkeeping.
        user.used_at = now      # keep alive

        # subtract from balance now, in case parallel requests allowed
        user.balance_ms -= est
        assert user.balance_ms >= 0
        if user.balance_ms > MAX_BALANCE_MS:
            user.balance_ms = MAX_BALANCE_MS

        user.add_active(req)

        writer.write(b"+OK\n")      # give affirmative response
        print(time.monotonic(), addr, req.uid, "OK")

        return CheckRet(user=user, est=est)

    def expire_users(self, max_age: int) -> None:
        """
        here once a period from background task
        """
        expired = []
        now = time.monotonic()
        oldest = now - max_age

        for uid, user in self.users.items():
            if user.used_at < oldest:
                expired.append(uid) # can't delete while iterating!
        for uid in expired:
            print(time.monotonic(), "expiring", uid)
            self.users.pop(uid)


    def fair_share_ms(self) -> float:
        """
        Return the rate at which users accumulate balance
        """

        nusers = len(self.users) or 1
        ms = self.query_sec_per_second * 1000 / nusers # get ms/second/user

        print(f"{nusers} users, fair share = {ms:.1} ms/sec")
        return ms

    async def handler(self,
                      reader: asyncio.StreamReader,
                      writer: asyncio.StreamWriter) -> None:
        """
        Run as task for each new connections
        """
        addr = writer.get_extra_info("peername")
        print(time.monotonic(), addr, "new connection")
        normal_close = True
        try:
            normal_close = await self.handle_request(addr, reader, writer)
        except:
            normal_close = False
            raise
        finally:
            if normal_close:
                print(time.monotonic(), addr, "closing")
                writer.close()
            else:
                print(time.monotonic(), addr, "aborting")
                writer.transport.abort() # ReSeT the connection, discard data
            await writer.wait_closed()
            print(time.monotonic(), addr, "closed")


    async def handle_request(self,
                             addr: SockAddr,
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
            print(time.monotonic(), f"{addr} EOF waiting for CHCK")
            return False

        cmd_str = cmd.strip().decode()
        if not cmd_str.startswith("CHCK "):
            # XXX handle SHOW & MULT commands?
            print(time.monotonic(), f"{addr} expected CHCK: {cmd_str}")
            writer.write(b"-HUH?\n")
            return True         # normal close to let error thru

        print(time.monotonic(), f"{addr} {cmd_str}")
        try:
            req = CheckReq.model_validate(json.loads(cmd_str[5:]))
        except (ValidationError, ValueError) as e:
            print(time.monotonic(), f"{addr} bad CHCK: {e!r}")
            writer.write(f"-ERR {e!r}".encode())
            return True         # normal close to let error thru

        ck = self.handle_check(addr, writer, req)
        if ck is None:
            return True

        try:
            uid = req.uid       # for logging

            # wait for TIME command
            cmd = await reader.readline()
            if not cmd:
                # here only if API closed before getting a response from ES
                # (caught an exception?)
                print(time.monotonic(), f"{addr} {uid} EOF waiting for TIME")
                return False

            cmd_str = cmd.decode().strip()
            if not cmd_str.startswith("TIME "):
                print(time.monotonic(), f"{addr} {uid} Bad cmd: {cmd_str}")
                writer.write(b"-HUH?\n")
                return True

            print(time.monotonic(), f"{addr} {uid} {cmd_str} {ck.user}")
            ms_str = cmd_str[5:]
            if not ms_str.isdigit():
                print(time.monotonic(), f"{addr} {uid} Bad TIME: {cmd_str}")
                writer.write(b"-MS??\n")
                return True

            ms = int(cmd_str[5:])
            ck.user.handle_time(ck.est, ms, req)
            print(time.monotonic(), f"{addr} {uid} AFTER {ck.user}")
            # no response sent
            return True             # normal close
        except ConnectionResetError:
            print(time.monotonic(), addr, uid, "connection reset")
            return False
        finally:
            ck.user.clear_active(req)
            print(time.monotonic(), addr, uid, "finally", ck.user)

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
        else:
            assert isinstance(addr, tuple) and len(addr) == 2
            # maybe pass reuse_port=True for faster restart?
            server = await asyncio.start_server(self.handler, "0.0.0.0", addr[1])

        addr = server.sockets[0].getsockname()
        print("Listening on", addr)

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
        parser.add_argument("--query-sec", type=float, default=THROTTLE_SERVER_SEC,
                            help=f"Query seconds per second (default: {THROTTLE_SERVER_SEC})")

    def handle(self, *args, **options):
        tserver = ThrottleServer(options["query_sec"])
        asyncio.run(tserver.listener(THROTTLE_SERVER_ADDR))
