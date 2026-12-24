# Fair Share Throttling

Version 0, December 2026, Phil Budne

This is https://github.com/philbudne/web-search/blob/exec-throttle/doc/fair-share.md

## Problems

1. Users doing quick queries are limited by quota counts AND rates.
2. Using the "high rate" group requires trust and supervision.
3. Users with slow queries may impact the system with VERY few queries.
4. Users with queries that take more than 30 seconds can end up running multiple queries.
5. Devious users have taken advantage of the fact that web sessions are not rate limited.

## Goals

1. Divide up the available query time pie into equal slices based on the number of active users.
2. Prevent users from running running many queries at once.
3. Apply rate controls to web sessions (be they humans or scripted browsers).

## Caveats

1. Staff users are not rate limited[1]
2. All pie slices are the same size[2]
3. The old two-tiered rate limiting scheme is still in place,
   but the new scheme doesn't help ordinary users, so it currently
   only applies to "hi rate" users.
4. Some users may not eat their "slice" of the pie at a given time.
5. You can't save/collect your pie slices for long.
6. No one else can eat your uneaten slices (pie may fall on the floor).
7. None of this applies to queries run in the background to generate email.

[1] disabled at the moment for easier testing.
[2] this COULD be fixed by giving users "weights" that give them larger slices.

## Solution

Feed more than one bird with one scone.

Limiting concurrent queries and rate limiting based on query time both
require careful (mutually exclusive) operation on data.

This could probably be done by writing scripts that run inside "redis"
the data cache server we currently use, BUT those scripts need to be
written in "lua", a language I have zero experience with, and they
would be hard(er) to debug!

SO, I've made a program called throttle-server that the web-search
backend interacts with.  Every effort has been made to be able operate
normally in case of failure (to "fail safe").

All users' (including staff) requests are passed to the
throttle-server so that it knows how many users are active.

The premise is that we can handle some number (one or more) streams of
continuous queries.  This number is configurable via the admin
"constance" section as `THROTTLE_SERVER_MULTIPLIER`, so it can be
adjusted on the fly.  Zero disables passing any requests to the
throttle-server and everything proceeds as before.

When greater than zero, the `THROTTLE_SERVER_MULTIPLIER` is multipled
by 1000 (to get milliseconds) and then divided by the number of
"active" users (to get milliseconds per second per user).  This is
known internally as "fair share milliseconds", the number of
milliseconds of query time a user is apportioned for each second since
their last query was accepted.

The initial guess for `THROTTLE_SERVER_MULTIPLIER` is 10. So if there
are ten active users (often the case), each user is entitled to run
back to back queries.  If there are twenty users, each user may only
have a query running half of the time therefore the query rate is
determined by the run time of their queries.  If there are only five
active users, a user can have two queries running at all times.

## Details

Each user has a "balance" of unused milliseconds.

When a user makes a new search request, their "pending balance" (their
existing balance, plus the number of seconds since their last accepted
query times the current fair share milliseconds are added).

A smoothed average of past query run times (along with a smoothed
absolute deviation) in milliseconds is kept for each user to generate
an estimated query time[3]

If the estimated query time is greater than or equal to their pending
balance, the query is accepted, and their balance is set to the
pending balance minus the estimate.

If their balance is insufficient, they are turned away with an HTTP
"Try Again Later" (429) response which includes an estimate of when
their balance will be sufficient (calculated by dividing their
shortfall by the fair share rate).

When the query returns successfully, the actual time is used to:
1. update the user's smoothed average
2. update the user's smoothed absolute deviation
3. adjust their balance

If the query was more expensive than estimated, their balance will go
down (and possibly negative).  If the query was cheaper, they get a
credit.

At no time may a user hold a balance higher than twice their estimated
next query.

The response is sent out with (de-facto) standard `X-RateLimit` headers
attached that indicate: How many queries the user could send and have
accepted (zero, one, or two), and, if the number is zero, how many
seconds to wait before one will be accepted.

Both the web client (see
https://github.com/philbudne/web-search/blob/exec-throttle/mcweb/frontend/src/app/services/rateLimitedBaseQuery.js)
and api-client (see
https://github.com/philbudne/api-client/blob/smartratelimit/mediacloud/api.py)
have been modified to respect the `X-RateLimit` information.

Before any of the above chicanery, a check is made as to whether:

1.  A request issued from a web session is one of the operations the
    web client normally makes in parallel, and that there isn't
    currently an operation of that type active AND there are no OTHER
    web operations currently active.

2.  For a request issued using an API Token, there isn't more than
    one other request active.

If the tests fail, the users is told to wait one estimated query's
worth of seconds before trying again.

[3] An exponentially decayed average is used to avoid needing to keep
a history. A new user gets an arbitrary initial balance, and their
estimate is set to the same number, so they're allowed to issue a
single query.  When the response to that query arrives, it's used to
initialize the users' smoothed average query times.

## Discussion

I started with ideas from "Defecit Round Robin" where what I call
"balance" is called "defecit".  Introducing weights is, unsurprisingly
known as "Weighted Deficit Round Robin (DWRR)"

"Dynamic Capacity Scaling" has the concept of continuously
recalculating the fair-share cap per user based on active demand
rather than total registered users.

### Other things to look at:

Dual-Tiered Token Bucket has the idea of per-user guranteed rate
bucket, plus a shared overflow bucket.

Useful search terms to include are "without queue" and "admission"

"Virtual Time Admission Control" is another framework for the problem:
"Virtual Time" can either be advanced at a fixed rate (ie; wall-clock
times a rate), which gives users a predictable guaranteed rate, or a
"work conserving" rate based on the actual work performed, which
maximizes utilization while protecing latency.  For each user a
"virtual finish time" is maintained.

More terms: "Queueless Virtual Clock"

"Burst Tolerance", "virtual time credit", and "burst window"
are terms for the maximum credit a user can hoard.
