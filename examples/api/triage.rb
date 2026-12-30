# Prints what is failing on one or more Resque instances, and can retry it.
#
#   export RESQUE_API_TOKEN=...
#   ruby triage.rb http://shop.example/resque/api http://blog.example/resque/api
#   ruby triage.rb --since 2026-01-31T00:00:00Z --retry Net::ReadTimeout http://shop.example/resque/api
require 'json'
require 'net/http'
require 'optparse'

class Client
  def initialize(url)
    @url = url.chomp('/')
  end

  def get(path, params = {})
    request Net::HTTP::Get, "#{path}?#{URI.encode_www_form(params)}"
  end

  def post(path, body)
    request Net::HTTP::Post, path, JSON.generate(body)
  end

  def each_page(params)
    return to_enum(:each_page, params) unless block_given?

    loop do
      page = get('/failures', params)
      yield page['failures']
      break unless page['next']
      params = params.merge(cursor: page['next'])
    end
  end

  private

  def request(type, path, body = nil)
    uri = URI(@url + path)
    headers = { 'Authorization' => "Bearer #{ENV.fetch('RESQUE_API_TOKEN')}", 'Content-Type' => 'application/json' }
    response = Net::HTTP.start(uri.host, uri.port, use_ssl: uri.scheme == 'https') do |http|
      http.request(type.new(uri, headers), body)
    end
    result = JSON.parse(response.body)
    raise "#{uri}: #{response.code} #{result['error']}" unless response.is_a?(Net::HTTPSuccess)
    result
  end
end

options = {}
OptionParser.new do |parser|
  parser.on('--since TIME', 'Only failures since this ISO 8601 time')
  parser.on('--retry EXCEPTION', 'Retry the failures with this exception')
end.parse!(into: options)

filter = options.slice(:since)
ARGV.each do |url|
  client = Client.new(url)
  info = client.get('/')
  puts "#{url}: #{info['pending']} pending, #{info['failed']} failed, #{info['working']}/#{info['workers']} workers busy"

  client.get('/failures/summary', filter)['groups'].each do |group|
    puts "  #{group['count']}x (#{group['retried']} retried) #{group['class']} in #{group['queue']}: " \
         "#{group['exception']}: #{group['last_error']}"
  end

  next unless options[:retry]

  client.each_page(filter.merge(exception: options[:retry], retried: false)) do |failures|
    next if failures.empty?
    result = client.post('/failures/retry', ids: failures.map { |failure| failure['id'] })
    puts "  Retried #{result['retried'].size}, skipped #{result['skipped'].size}"
  end
end
