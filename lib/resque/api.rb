require 'sinatra/base'
require 'resque'
require 'resque/api/record'

module Resque
  # A JSON API for monitoring Resque and triaging failed jobs.
  # See docs/API.md for the endpoints.
  class API < Sinatra::Base
    DEFAULT_LIMIT = 100
    MAX_LIMIT = 1000

    # These guard browser sessions, and turn an escaped slash in a queue name
    # into a path separator. Every request here is authorized and every write has
    # to be JSON, which a browser doesn't send across sites on its own.
    disable :protection
    set :host_authorization, { permitted_hosts: [] }

    disable :static, :x_cascade, :show_exceptions, :raise_errors

    # Replaces the token check. The block gets the request and returns :write,
    # :read, or nil to refuse it.
    def self.authorize(&block)
      @authorize = block
    end

    def self.access_for(request)
      return @authorize.call(request) if @authorize

      token = request.env['HTTP_AUTHORIZATION'].to_s[/\ABearer +(\S+)\z/i, 1].to_s
      { 'RESQUE_API_TOKEN' => :write, 'RESQUE_API_READ_TOKEN' => :read }.each do |name, access|
        return access if !token.empty? && Rack::Utils.secure_compare(ENV[name].to_s, token)
      end
      nil
    end

    before do
      content_type :json

      access = self.class.access_for(request)
      refuse 401, 'Missing or unknown token' unless access
      next if request.safe?

      refuse 403, 'Read-only access' unless access == :write
      refuse 415, 'Send writes as application/json' unless request.media_type == 'application/json'
    end

    before(/\/failures.*/) do
      refuse 501, "Failures are kept at #{Resque::Failure.url}" if Resque::Failure.url
    end

    get '/' do
      json Resque.info.except(:servers).merge(version: Resque::VERSION, failed: Resque::Failure.count)
    end

    get '/queues' do
      json queues: Resque.queue_sizes.sort.map { |name, size| { name: name, size: size } }
    end

    delete '/queues/:queue' do
      check_queue
      Resque.remove_queue(params[:queue])
      204
    end

    get '/queues/:queue/jobs' do
      check_queue
      offset = integer_param(:offset, 0, 0..)
      jobs = Resque.redis.lrange(queue_key, offset, offset + limit - 1)

      json size: Resque.size(params[:queue]),
           jobs: jobs.map.with_index(offset) { |raw, index| Record.new(queue_key, index, raw).summary }
    end

    delete '/queues/:queue/jobs/:id' do
      job = Record.walk(queue_key).find { |record| record.id == params[:id] }
      refuse 404, 'No such job' unless job&.remove
      204
    end

    get '/failures' do
      page = matching_failures.first(limit + 1)
      failures = page.first(limit)

      json failures: failures.map(&:summary),
           next: ("#{failures.last.index}:#{failures.last.key}" if page.size > limit)
    end

    get '/failures/summary' do
      groups = matching_failures.each_with_object({}) do |failure, seen|
        group = seen[[failure.queue, failure.class_name, failure.exception]] ||= { count: 0, retried: 0, last: failure }
        group[:count] += 1
        group[:retried] += 1 if failure.retried?
        group[:first] = failure
      end

      json groups: groups.values.sort_by { |group| -group[:count] }.map { |group| summarize(**group) }
    end

    get '/failures/:id' do
      failure = all_failures.find { |record| record.id == params[:id] }
      refuse 404, 'No such failure' unless failure
      json failure.details
    end

    post '/failures/retry' do
      change_failures(:retried, &:retry)
    end

    post '/failures/remove' do
      change_failures(:removed) { |failure| 'not_found' unless failure.remove }
    end

    post '/failures/clear' do
      # Ignoring a filter or IDs would remove far more than was asked for.
      narrowed = !request.query_string.empty? || !['', '{}'].include?(request.body&.read.to_s.strip)
      refuse 400, 'Clearing removes all failures, so it takes no filters or IDs' if narrowed

      Resque::Failure.clear
      204
    end

    get '/workers' do
      ids = Resque.data_store.worker_ids.sort
      values = ids.empty? ? {} : Resque.data_store.workers_map(ids + ids.map { |id| "#{id}:started" })
      heartbeats = Resque.data_store.all_heartbeats

      workers = ids.map do |id|
        host, pid, queues = Worker.split_id(id)
        job = Resque.decode(values["worker:#{id}"])
        {
          id: id,
          host: host,
          pid: pid.to_i,
          queues: queues.to_s.split(','),
          started_at: Record.iso8601(values["worker:#{id}:started"]),
          heartbeat_at: Record.iso8601(heartbeats[id]),
          job: job && {
            queue: job['queue'],
            class: Record.class_name(job['payload']),
            payload: job['payload'],
            started_at: Record.iso8601(job['run_at'])
          }
        }
      end
      json workers: workers
    end

    error Sinatra::NotFound do
      refuse 404, 'No such endpoint'
    end

    error Sinatra::BadRequest do
      refuse 400, 'Bad request'
    end

    error ::Redis::BaseConnectionError do
      refuse 503, "Can't connect to Redis"
    end

    error do
      refuse 500, 'Internal server error'
    end

    private

    def json(body)
      Resque.encode(body)
    end

    def refuse(status, message)
      content_type :json
      halt status, json(error: message)
    end

    def integer_param(name, default, range)
      return default unless params[name]

      value = Integer(params[name], 10, exception: false)
      refuse 400, "Invalid #{name}" unless value && range.cover?(value)
      value
    end

    def limit
      integer_param(:limit, DEFAULT_LIMIT, 1..MAX_LIMIT)
    end

    def queue_key
      "queue:#{params[:queue]}"
    end

    def check_queue
      refuse 404, 'No such queue' unless Resque.queues.include?(params[:queue])
    end

    # Newest first, one list after the other for backends that have several.
    def all_failures(position = nil, first_key = nil, &block)
      return to_enum(:all_failures, position, first_key) unless block

      keys = Resque::Failure.queues.map(&:to_s).sort
      keys = keys.drop_while { |key| key != first_key } if first_key
      keys.each { |key| FailureRecord.walk(key, (position if key == first_key), &block) }
    end

    def matching_failures
      since = Time.iso8601(params[:since]).utc.iso8601 if params[:since]
      refuse 400, 'Invalid retried, expected true or false' unless [nil, 'true', 'false'].include?(params[:retried])
      position, key = params[:cursor]&.match(/\A(\d+):(.+)\z/)&.captures
      refuse 400, 'Invalid cursor' if params[:cursor] && !Resque::Failure.queues.map(&:to_s).include?(key)

      all_failures(position&.to_i, key).lazy.select do |failure|
        (!params[:queue] || failure.queue == params[:queue]) &&
          (!params[:class] || failure.class_name == params[:class]) &&
          (!params[:exception] || failure.exception == params[:exception]) &&
          (!params[:retried] || failure.retried?.to_s == params[:retried]) &&
          (!since || failure.failed_at.to_s >= since)
      end
    rescue ArgumentError
      refuse 400, 'Invalid since, expected an ISO 8601 time'
    end

    def summarize(count:, retried:, first:, last:)
      {
        queue: last.queue,
        class: last.class_name,
        exception: last.exception,
        count: count,
        retried: retried,
        first_failed_at: first.failed_at,
        last_failed_at: last.failed_at,
        last_error: last.data['error'],
        last_id: last.id
      }
    end

    # Runs the block on every failure asked for. It returns the reason if the
    # failure was left alone.
    def change_failures(done)
      ids = requested_ids
      missing = ids.to_set
      found = {}
      all_failures.each do |failure|
        found[failure.id] = failure if missing.delete?(failure.id)
        break if missing.empty?
      end

      skipped = ids.filter_map do |id|
        reason = found[id] ? yield(found[id]) : 'not_found'
        { id: id, reason: reason } if reason
      end
      json done => ids - skipped.map { |skip| skip[:id] }, skipped: skipped
    end

    def requested_ids
      body = Resque.decode(request.body&.read.to_s)
      ids = body['ids'] if body.is_a?(Hash)
      valid = ids.is_a?(Array) && ids.size.between?(1, MAX_LIMIT) && ids.all?(String)
      refuse 400, "Expected {\"ids\": [...]} with 1 to #{MAX_LIMIT} IDs" unless valid
      ids.uniq
    rescue Helpers::DecodeException
      refuse 400, 'Invalid JSON'
    end
  end
end
