require 'test_helper'
require 'rack/test'
require 'resque/api'
require 'resque/failure/redis'
require 'resque/failure/redis_multi_queue'

describe Resque::API do
  include Rack::Test::Methods

  def app
    Resque::API
  end

  before do
    ENV['RESQUE_API_TOKEN'] = 'full'
    ENV['RESQUE_API_READ_TOKEN'] = 'read'
    header 'Authorization', 'Bearer full'
    header 'Content-Type', 'application/json'
  end

  after do
    ENV.delete('RESQUE_API_TOKEN')
    ENV.delete('RESQUE_API_READ_TOKEN')
    Resque::API.authorize
  end

  def json
    Resque.decode(last_response.body)
  end

  def post_ids(action, *ids)
    post "/failures/#{action}", Resque.encode(ids: ids)
    assert_equal 200, last_response.status, last_response.body
    json
  end

  def fail_job(klass = 'SomeJob', queue: 'jobs', error: RuntimeError.new('boom'), args: [1])
    Resque::Failure.create(exception: error, worker: Resque::Worker.new(queue), queue: queue,
                           payload: { 'class' => klass, 'args' => args })
  end

  def list_failures(query = '')
    get "/failures#{query}"
    assert_equal 200, last_response.status, last_response.body
    json['failures']
  end

  describe "access" do
    it "refuses everything when no token is configured" do
      ENV['RESQUE_API_TOKEN'] = ''
      ENV.delete('RESQUE_API_READ_TOKEN')

      ['Bearer full', 'Bearer ', 'Bearer', ''].each do |value|
        header 'Authorization', value
        get '/'
        assert_equal 401, last_response.status, value.inspect
      end
    end

    it "only lets the read token read" do
      Resque.push(:jobs, class: 'SomeJob', args: [])
      header 'Authorization', 'Bearer read'

      get '/queues'
      assert_equal 200, last_response.status
      delete '/queues/jobs'
      assert_equal 403, last_response.status
      assert_equal 1, Resque.size(:jobs)

      header 'Authorization', 'Bearer wrong'
      get '/queues'
      assert_equal 401, last_response.status
    end

    it "can be decided by the application" do
      Resque::API.authorize { |request| :read if request.env['HTTP_X_USER'] == 'patrick' }

      get '/'
      assert_equal 401, last_response.status
      header 'X-User', 'patrick'
      get '/'
      assert_equal 200, last_response.status
      delete '/queues/jobs'
      assert_equal 403, last_response.status
    end

    it "refuses writes a browser could send across sites" do
      fail_job
      ['application/x-www-form-urlencoded', 'text/plain', nil].each do |type|
        header 'Content-Type', type
        post '/failures/remove', Resque.encode(ids: [Resque::Failure.all['failure_id']])
        assert_equal 415, last_response.status
      end
      assert_equal 1, Resque::Failure.count
    end
  end

  it "answers errors as JSON" do
    get '/nope'
    assert_equal [404, 'No such endpoint'], [last_response.status, json['error']]

    Resque.stubs(:info).raises(Redis::CannotConnectError)
    get '/'
    assert_equal [503, "Can't connect to Redis"], [last_response.status, json['error']]

    Resque.stubs(:info).raises('oops')
    get '/'
    assert_equal [500, 'Internal server error'], [last_response.status, json['error']]
    assert_equal 'application/json', last_response.media_type
  end

  it "reports the totals" do
    Resque.push(:jobs, class: 'SomeJob', args: [])
    with_failure_backend(Resque::Failure::RedisMultiQueue) do
      fail_job
      get '/'
    end

    assert_equal [1, 1, Resque::VERSION], json.values_at('pending', 'failed', 'version')
  end

  describe "queues" do
    before do
      3.times { |i| Resque.push('mail/urgent', class: 'SomeJob', args: [i]) }
      Resque.push(:jobs, class: 'SomeJob', args: [])
    end

    it "lists queues and pages through their jobs in the order they will run" do
      get '/queues'
      assert_equal [{ 'name' => 'jobs', 'size' => 1 }, { 'name' => 'mail/urgent', 'size' => 3 }], json['queues']

      get '/queues/mail%2Furgent/jobs?offset=1&limit=1'
      assert_equal 3, json['size']
      assert_equal [[1]], json['jobs'].map { |job| job['payload']['args'] }
    end

    it "removes a queue" do
      delete '/queues/mail%2Furgent'
      assert_equal 204, last_response.status
      assert_equal ['jobs'], Resque.queues

      delete '/queues/mail%2Furgent'
      assert_equal 404, last_response.status
    end

    it "removes one job, however it was encoded" do
      2.times { Resque.redis.rpush('queue:jobs', '{"class": "SomeJob", "args": [1.0e2]}') }
      get '/queues/jobs/jobs'
      id = json['jobs'].last['id']

      delete "/queues/jobs/jobs/#{id}"
      assert_equal 204, last_response.status
      assert_equal 2, Resque.size(:jobs)

      delete "/queues/jobs/jobs/nope"
      assert_equal 404, last_response.status
    end
  end

  it "shows what workers are doing" do
    idle = Resque::Worker.new(:jobs, 'mail:urgent')
    busy = Resque::Worker.new(:jobs)
    busy.to_s = 'host:42:jobs'
    [idle, busy].each(&:register_worker)
    busy.heartbeat!(Time.utc(2026, 1, 2, 3, 4, 5))
    busy.working_on(Resque::Job.new(:jobs, 'class' => 'SomeJob', 'args' => [1]))

    get '/workers'
    workers = json['workers'].to_h { |worker| [worker['id'], worker] }

    assert_nil workers[idle.to_s]['job']
    assert_equal ['jobs', 'mail:urgent'], workers[idle.to_s]['queues']
    assert_equal ['host', 42, '2026-01-02T03:04:05Z'], workers['host:42:jobs'].values_at('host', 'pid', 'heartbeat_at')
    assert_equal ['SomeJob', [1]], workers['host:42:jobs']['job'].then { |job| [job['class'], job['payload']['args']] }
    assert Time.iso8601(workers['host:42:jobs']['started_at'])
  end

  it "names the job class inside an Active Job" do
    wrapper = 'ActiveJob::QueueAdapters::ResqueAdapter::JobWrapper'
    fail_job(wrapper, args: [{ 'job_class' => 'WelcomeJob', 'arguments' => [7] }])

    assert_equal ['WelcomeJob'], list_failures('?class=WelcomeJob').map { |failure| failure['class'] }
    assert_equal wrapper, list_failures.first['payload']['class']
  end

  [Resque::Failure::Redis, Resque::Failure::RedisMultiQueue].each do |backend|
    describe "failures in #{backend}" do
      before do
        @previous_backend = Resque::Failure.backend
        Resque::Failure.backend = backend
      end

      after { Resque::Failure.backend = @previous_backend }

      it "pages through failures without skipping any while others are added and removed" do
        5.times { |i| fail_job(args: [i], queue: i.even? ? 'mail' : 'jobs') }
        expected = list_failures.map { |failure| failure['id'] }

        get '/failures?limit=2'
        page, cursor = json.values_at('failures', 'next')
        fail_job(args: ['new'], queue: 'jobs')
        post_ids('remove', page.first['id'])
        seen = page.map { |failure| failure['id'] }
        while cursor
          get "/failures?limit=2&cursor=#{cursor}"
          page, cursor = json.values_at('failures', 'next')
          seen += page.map { |failure| failure['id'] }
        end

        assert_equal expected.sort, (seen.uniq & expected).sort
      end

      it "retries each failure once, whatever its position" do
        3.times { |i| fail_job(args: [i]) }
        ids = list_failures.map { |failure| failure['id'] }

        post_ids('remove', ids.last)
        assert_equal [ids[1]], post_ids('retry', ids[1])['retried']
        assert_equal [[1]], Resque.peek(:jobs, 0, 10).map { |job| job['args'] }

        result = post_ids('retry', ids[0], ids[1], ids[2])
        assert_equal [ids[0]], result['retried']
        assert_equal({ ids[1] => 'already_retried', ids[2] => 'not_found' },
                     result['skipped'].to_h { |skip| skip.values_at('id', 'reason') })
        assert_equal 2, Resque.size(:jobs)
        assert_equal ids[0..1], list_failures('?retried=true').map { |failure| failure['id'] }
      end

      it "clears all failures, but not when asked for only some" do
        ['mail', 'jobs'].each { |queue| fail_job(queue: queue) }

        [['?queue=mail', ''], ['', '{"ids": ["1"]}']].each do |query, body|
          post "/failures/clear#{query}", body
          assert_equal 400, last_response.status
        end
        assert_equal 2, Resque::Failure.count

        post '/failures/clear'
        assert_equal 204, last_response.status
        assert_equal 0, Resque::Failure.count
      end
    end
  end

  describe "failures" do
    it "enqueues the job once when two retries read the same failure" do
      fail_job
      first, second = Array.new(2) { Resque::API::FailureRecord.walk('failed').first }

      assert_nil first.retry
      assert_equal 'not_found', second.retry
      assert_equal 1, Resque.size(:jobs)
      assert_equal 1, Resque::Failure.count
    end

    it "retries and removes the right failure after it has moved" do
      4.times { |i| fail_job(args: [i]) }
      last, third, second, first = Resque::API::FailureRecord.walk('failed').to_a
      assert first.remove

      assert_nil third.retry
      assert last.remove
      assert_equal [[2]], Resque.peek(:jobs, 0, 10).map { |job| job['args'] }
      assert_equal [second.id, third.id], Resque::Failure.all(0, 10).map { |failure| failure['failure_id'] }
      assert_equal [false, true], Resque::Failure.all(0, 10).map { |failure| failure.key?('retried_at') }
    end

    it "handles failures without an ID, and ones that can't be retried" do
      with_failure_id_generation(false) { fail_job }
      Resque.redis.rpush('failed', '')
      Resque::Failure.create(exception: RuntimeError.new, worker: 'w', queue: 'jobs',
                             payload: { 'class' => nil, 'args' => ['{'] })

      unprocessable, broken, without_id = list_failures.map { |failure| failure['id'] }
      result = post_ids('retry', unprocessable, broken, without_id)
      assert_equal [without_id], result['retried']
      assert_equal ['not_retryable'], result['skipped'].map { |skip| skip['reason'] }.uniq

      assert_equal [broken], post_ids('remove', broken)['removed']
      assert_equal 2, Resque::Failure.count
    end

    it "filters, and shows the backtrace of a single failure" do
      with_fake_time(Time.utc(2026, 1, 1)) { fail_job('OldJob') }
      with_fake_time(Time.utc(2026, 1, 3)) { fail_job('NewJob', queue: 'mail', error: IOError.new('disk')) }

      ['?class=NewJob', '?queue=mail', '?exception=IOError', '?since=2026-01-02T00:00:00Z'].each do |query|
        assert_equal ['NewJob'], list_failures(query).map { |failure| failure['class'] }, query
      end

      failure = list_failures.first
      refute failure.key?('backtrace')
      get "/failures/#{failure['id']}"
      assert_equal failure.merge('backtrace' => []), json
      assert_equal '2026-01-03T00:00:00Z', json['failed_at']
    end

    it "understands the time zones workers record" do
      ['2026/01/01 09:00:00 JST', '2025/12/31 19:00:00 EST', '2026/01/01 03:00:00 +03', 'soon'].each do |time|
        Resque.redis.rpush('failed', Resque.encode(failed_at: time))
      end

      assert_equal [nil] + ['2026-01-01T00:00:00Z'] * 3, list_failures.map { |failure| failure['failed_at'] }
    end

    it "summarizes failures by queue, class and exception" do
      with_fake_time(Time.utc(2026, 1, 1)) { fail_job }
      with_fake_time(Time.utc(2026, 1, 2)) { fail_job(error: RuntimeError.new('latest')) }
      fail_job('OtherJob')
      latest = list_failures.find { |failure| failure['error'] == 'latest' }
      post_ids('retry', latest['id'])

      get '/failures/summary'
      assert_equal [2, 1], json['groups'].map { |group| group['count'] }
      assert_equal({ 'queue' => 'jobs', 'class' => 'SomeJob', 'exception' => 'RuntimeError', 'count' => 2,
                     'retried' => 1, 'first_failed_at' => '2026-01-01T00:00:00Z',
                     'last_failed_at' => '2026-01-02T00:00:00Z', 'last_error' => 'latest',
                     'last_id' => latest['id'] }, json['groups'].first)
    end

    it "refuses invalid requests" do
      ['limit=0', 'limit=1001', 'limit=x', 'cursor=1:other', 'cursor=x', 'since=yesterday', 'retried=1'].each do |query|
        get "/failures?#{query}"
        assert_equal 400, last_response.status, query
      end

      ['', '{', '[]', '{}', '{"ids": []}', '{"ids": [1]}', '{"ids": "all"}'].each do |body|
        post '/failures/retry', body
        assert_equal 400, last_response.status, body
      end
    end

    it "says where failures are when they aren't in Redis" do
      elsewhere = Class.new(Resque::Failure::Base) { def self.url = 'https://errors.example' }

      with_failure_backend(elsewhere) do
        get '/failures'
        assert_equal 501, last_response.status
        assert_includes json['error'], 'https://errors.example'
      end
    end
  end
end
