"""
Test driver for throttle-server

reads summarized (CSV) version of requests.log (JSON) files
"""

import asyncio
import csv
import datetime as dt
import json
import logging
import time
from dataclasses import dataclass

# PyPI:
from django.core.management.base import BaseCommand

# mcweb/
from settings import THROTTLE_SERVER_ADDR, THROTTLE_SERVER_SEC, PROVIDERS_TIMEOUT

logger = logging.getLogger(__name__)

@dataclass
class TestReq:
    start: float
    user: str
    ep: str
    ms: int
    session: bool

STAFF = {
    # usernames as they appear in requests.log (JSON)
    'Sous-Chef',
    'aperhala',
    'elboardman@gmail.com',
    'fbermejoa@gmail.com',
    'feminicide-story-processor-bot',
    'fewsnet',
    'phil.budne',
    'phil.budne@gmail.com',
    'r.bhargava@northeastern.edu',
    'rss-fetcher',
    'ryan.mcgrady@gmail.com',
}

def is_staff(user: str) -> bool:
    return user.endswith(("@mediacloud.org", "@northeastern.edu")) or user in STAFF

def read_csv(fname: str) -> list[TestReq]:
    """
    read phil's CSV summarized requests.log files
    """

    requests = []
    skipped = set()
    with open(fname) as f:
        for row in csv.DictReader(f):
            user = row["user"]
            if is_staff(user):
                if user not in skipped:
                    logger.info("skipping staff user %s", user)
                    skipped.add(user)
                continue
            ts = dt.datetime.fromisoformat(row["ts"] + "+00:00")
            ep = row["endpoint"]
            ms = int(row["ms"])
            session = row["ua"].startswith("Mozilla/")
            start = ts.timestamp() - ms/1000
            requests.append(TestReq(start=start, ep=ep, user=user, ms=ms, session=session))
    return requests

def read_json(fname: str) -> list[TestReq]:
    """
    read requests.log JSON file
    """
    requests = []
    skipped = set()
    with open(fname) as f:
        for line in f:
            j = json.loads(line.strip())

            user = j["user"]
            if is_staff(user):
                if user not in skipped:
                    logger.info("skipping staff user %s", user)
                    skipped.add(user)
                continue
            ts = dt.datetime.fromisoformat(j["timestamp"] + "+00:00")
            path = j["path"]
            if not path.startswith("/api/search/"):
                continue
            ep = path.split("/")[3]
            sec = j["duration"]
            start = ts.timestamp() - sec
            session = j["has_session"]
            requests.append(TestReq(start=start, ep=ep, user=user, ms=int(sec*1000), session=session))
    return requests

class TestRunner:
    """
    class to read a summaried requests.log file
    and drive a throttle-server running in another process.

    Each request runs as an async task.
    """
    async def run(self, fname: str, csv_file: bool):
        logger.info("Running test with input %s", fname)
        if csv_file:
            requests = read_csv(fname)
        else:
            requests = read_json(fname)
        requests.sort(key=lambda x: x.start) # sort in place
        t0 = requests[0].start

        taskid = 1
        logger.info("%d requests; %d minutes", len(requests), int((requests[-1].start - requests[0].start)/60))
        last = 0
        async with asyncio.TaskGroup() as tg:
            for req in requests:
                req.start = round(req.start - t0, 6) # make time zero based
                delay = req.start - last
                if delay > 0:
                    await asyncio.sleep(delay)
                tg.create_task(self.req_task(taskid, req))
                taskid += 1
                last = req.start

    async def req_task(self, _id: int, req: TestReq):
        """
        run as task to simulate one user request
        """
        reader, writer = await asyncio.open_unix_connection(THROTTLE_SERVER_ADDR)
        chk = json.dumps({"uid": req.user, "ep": req.ep, "session": req.session})
        writer.write(f"CHCK {chk}\n".encode())
        logger.info("%d CHECK req %r", _id, req)
        bytes = await reader.readline()
        resp = bytes.decode().strip()
        logger.info("%d CHECK resp %r => %s", _id, req, resp)
        if not resp:
            logger.info("%d EOF", _id)
        elif resp[0] == "+":
            logger.info("%d sleep %d", _id, req.ms)
            await asyncio.sleep(req.ms/1000)
            logger.info("%d TIME req %d", _id, req.ms)
            writer.write(f"TIME {req.ms}\n".encode())
            bytes = await reader.readline()
            logger.info("%d TIME resp %r => %s", _id, req, bytes.decode().strip())
            writer.close() # closes underlying transport for reader & writer

class Command(BaseCommand):
    help = 'Test throttle-server'

    def add_arguments(self, parser):
        parser.add_argument("--csv", action="store_true")
        parser.add_argument("file")

    def handle(self, *args, **options):
        t = TestRunner()
        asyncio.run(t.run(options["file"], options["csv"]))
