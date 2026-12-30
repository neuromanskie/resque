JSON API
========

`Resque::API` is a JSON API over the same data as resque-web, for command line
tools, custom front ends, dashboards and agents. It's built around triage: see
what is failing, look closer, then retry or remove exactly those jobs.


Setup
-----

`resque-web` and the bundled `config.ru` serve it at `/api`. In Rails, mount it
above `Resque::Server` if they share a path:

``` ruby
require 'resque/api'

mount Resque::API, at: '/resque/api'
mount Resque::Server, at: '/resque'
```

Every request needs a token, and without one configured all of them are refused:

| Variable | Access |
|---|---|
| `RESQUE_API_TOKEN` | Everything |
| `RESQUE_API_READ_TOKEN` | Reading only |

    $ curl -H "Authorization: Bearer $RESQUE_API_TOKEN" http://localhost:5678/api/

To decide access some other way, return `:write`, `:read` or `nil` from a block.
It replaces the token check:

``` ruby
Resque::API.authorize do |request|
  :write if request.env['warden'].user&.admin?
end
```

Reading includes the arguments of jobs, so treat a read token as access to
whatever your jobs are passed.


Endpoints
---------

| | |
|---|---|
| `GET /` | Totals, and the Resque version |
| `GET /queues` | Queues and their sizes |
| `GET /queues/:queue/jobs` | Jobs in the order they will run. Takes `offset` and `limit` |
| `DELETE /queues/:queue` | Remove a queue and its jobs |
| `DELETE /queues/:queue/jobs/:id` | Remove one job |
| `GET /workers` | Workers, their last heartbeat, and the job they are running |
| `GET /failures` | Failures, newest first. Takes `cursor`, `limit` and the filters below |
| `GET /failures/summary` | Failures counted by queue, class and exception. Takes the filters below |
| `GET /failures/:id` | One failure, with its backtrace |
| `POST /failures/retry` | Retry failures |
| `POST /failures/remove` | Remove failures |
| `POST /failures/clear` | Remove all failures, including any that came in since you last looked. Takes no filters |

`limit` is 100 unless given, and at most 1000. Escape slashes in queue names as
`%2F`. Times are ISO 8601 in UTC. Writes have to be sent as `application/json`,
including `DELETE`.

Errors have a matching status and a message: `{"error": "No such queue"}`.

### Filters

`queue`, `class`, `exception`, `retried` (`true` or `false`), and `since`, an
ISO 8601 time.

`class` is the job's own class, also for Active Job. `payload` is what is stored.

### Paging through failures

Pass `next` from one response as `cursor` in the following request, until it is
`null`. Failures that are added or removed in the meantime never cause one to be
skipped, but can cause one to be repeated.

### Retrying and removing

Both take up to 1000 IDs:

    $ curl -H "Authorization: Bearer $RESQUE_API_TOKEN" -H "Content-Type: application/json" \
        -d '{"ids": ["0b8a5c0e-...", "77f1d2c4-..."]}' http://localhost:5678/api/failures/retry

``` json
{
  "retried": ["0b8a5c0e-..."],
  "skipped": [{ "id": "77f1d2c4-...", "reason": "already_retried" }]
}
```

| Reason | |
|---|---|
| `already_retried` | It was retried before. If the job failed again, that is a new failure |
| `not_found` | It was removed, or another request changed it first |
| `not_retryable` | Its payload doesn't name a job class |

A failure is retried at most once, so a request that timed out is safe to send
again. A retried failure stays in the list, with `retried_at` set, until it is
removed.


IDs
---

A failure's ID is its [`failure_id`](FAILURE_IDS.md). If you supply your own,
they need to be unique. Failures without one, and queued jobs, are identified by
a digest of their content. Identical jobs therefore share an ID, and removing it
removes one of them.

Finding IDs means reading the list, so one request with many IDs is much faster
than many requests with one.


Limits
------

* Failed jobs can be retried, but new jobs can't be enqueued. That would let a
  token run any job class with any arguments.
* Failures have to be in Redis. With another failure backend that has its own
  URL, the failure endpoints answer with 501.
* Failure times are stored with a time zone abbreviation, and some of those are
  shared. `CST`, for instance, is always read as North American.

[`examples/api/triage.rb`](../examples/api/triage.rb) is a small client that
sums up and retries failures across several Resque instances.
