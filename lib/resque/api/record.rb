require 'digest'
require 'time'

module Resque
  class API < Sinatra::Base
    # A queued or failed job as it is stored in a Redis list.
    #
    # Positions shift as other jobs come and go, so a record is identified and
    # changed by its content. The stored string is kept because encoding the
    # decoded job again doesn't always give the same bytes.
    class Record
      BATCH_SIZE = 1000
      ACTIVE_JOB_WRAPPER = 'ActiveJob::QueueAdapters::ResqueAdapter::JobWrapper'

      attr_reader :key, :index, :raw

      # Yields the records of a list from last to first, starting below
      # `position`. In this direction a record can come up twice when others are
      # removed in the meantime, but none is skipped.
      def self.walk(key, position = nil)
        return to_enum(:walk, key, position) unless block_given?

        position = [position, Resque.redis.llen(key)].compact.min
        while position > 0
          start = [position - BATCH_SIZE, 0].max
          Resque.redis.lrange(key, start, position - 1).each_with_index.reverse_each do |raw, i|
            yield new(key, start + i, raw)
          end
          position = start
        end
      end

      # The name of the job's class, which for Active Job is inside the arguments.
      def self.class_name(payload)
        return unless payload.is_a?(Hash)

        job = Array(payload['args']).first if payload['class'] == ACTIVE_JOB_WRAPPER
        (job['job_class'] if job.is_a?(Hash)) || payload['class']
      end

      # DateTime knows more time zone abbreviations than Time does.
      def self.iso8601(time)
        DateTime.parse(time).to_time.utc.iso8601 if time
      rescue ArgumentError, TypeError
        nil
      end

      def initialize(key, index, raw)
        @key = key
        @index = index
        @raw = raw
      end

      def id
        (data['failure_id'] || Digest::SHA1.hexdigest(raw)).to_s
      end

      def data
        @data ||= begin
          decoded = Resque.decode(raw)
          decoded.is_a?(Hash) ? decoded : {}
        rescue Helpers::DecodeException
          {}
        end
      end

      # Removes one copy, returning whether it was still there. Redis searches
      # from the end that is closer.
      def remove
        count = index * 2 > Resque.redis.llen(key) ? -1 : 1
        Resque.redis.lrem(key, count, raw) > 0
      end

      def summary
        { id: id, class: self.class.class_name(data), payload: data }
      end
    end

    class FailureRecord < Record
      TIME_FORMAT = '%Y/%m/%d %H:%M:%S %Z'

      # Only searches the list if the failure is no longer at its position.
      REPLACE = <<~LUA
        local key, index, old, new = KEYS[1], ARGV[1], ARGV[2], ARGV[3]
        if redis.call('LINDEX', key, index) == old then
          redis.call('LSET', key, index, new)
          return 1
        end
        if redis.call('LINSERT', key, 'BEFORE', old, new) > 0 then
          return redis.call('LREM', key, 1, old)
        end
        return 0
      LUA

      def queue
        data['queue']
      end

      def payload
        data['payload'].is_a?(Hash) ? data['payload'] : {}
      end

      def class_name
        self.class.class_name(payload)
      end

      def exception
        data['exception']
      end

      def failed_at
        self.class.iso8601(data['failed_at'])
      end

      def retried_at
        self.class.iso8601(data['retried_at'])
      end

      def retried?
        !data['retried_at'].nil?
      end

      # Marks the failure as retried and only then enqueues the job, so that of
      # several simultaneous retries just one goes through. Returns the reason
      # when it doesn't.
      def retry
        return 'already_retried' if retried?
        return 'not_retryable' if payload['class'].to_s.empty? || queue.to_s.empty?

        retried = Resque.encode(data.merge('retried_at' => Time.now.strftime(TIME_FORMAT)))
        return 'not_found' unless Resque.redis.eval(REPLACE, keys: [key], argv: [index, raw, retried]) == 1

        Job.create(queue, payload['class'], *payload['args'])
        nil
      end

      def summary
        {
          id: id,
          queue: queue,
          class: class_name,
          payload: data['payload'],
          exception: exception,
          error: data['error'],
          worker: data['worker'],
          failed_at: failed_at,
          retried_at: retried_at
        }
      end

      def details
        summary.merge(backtrace: data['backtrace'])
      end
    end
  end
end
