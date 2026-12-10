# frozen_string_literal: true

require_relative 'errors'
require_relative 'pool'
require_relative 'request'
require_relative 'prepared_statement'
require_relative 'session_guard'
require_relative 'session'
require_relative 'transaction'

module PgPipeline
  class Client
    attr_reader :guard

    def self.open(connection_args = nil, **opts)
      client = new(connection_args, **opts).start
      yield client
    ensure
      client&.close
    end

    def initialize(connection_args = nil, guard: :default, **pool_opts)
      @guard = SessionGuard.normalize_mode!(guard)
      @pool = Pool.new(connection_args, **pool_opts)
      @owner_thread = nil
      @scheduler = nil
      @started = false
    end

    def start
      raise Error, 'client already started' if @started

      scheduler = Fiber.scheduler
      raise Error, 'client start requires an active Fiber scheduler' unless scheduler

      pool.start
      @owner_thread = Thread.current
      @scheduler = scheduler
      @started = true
      self
    end

    def query(sql, params = RequestOps::EMPTY_PARAMS)
      assert_usable!
      sql = RequestOps.snapshot_sql(sql)
      SessionGuard.assert_multiplexable_normalized!(sql, mode: guard)

      await { Request.build(sql, params) }
    end

    def prepare(name, sql, param_types = nil, typed: false)
      assert_usable!
      sql = RequestOps.snapshot_sql(sql)
      SessionGuard.assert_multiplexable_normalized!(sql, mode: guard)
      pool.prepare_statement(self, name, sql, param_types, typed: typed)
    end

    def session
      assert_usable!

      pool.with_pinned do |conn|
        session = Session.new(conn)
        begin
          yield session
        ensure
          session.__send__(:close!)
        end
      end
    end

    def transaction(&block)
      assert_usable!

      pool.with_pinned do |conn|
        tx = Transaction.new(conn)
        begin
          tx.run(&block)
        ensure
          tx.__send__(:close!)
        end
      end
    end

    def stats
      assert_usable!
      pool.stats
    end

    def close = shutdown(:graceful_close)
    def abort! = shutdown(:abort!)

    private

    attr_reader :pool

    def query_prepared(statement, params)
      assert_usable!

      await do
        request = Request.prepared_query(statement, params: params)
        pool.bind_type_map(request, statement) if statement.typed?
        request
      end
    end

    def await(&build)
      request = submit(&build)
      request.wait
    ensure
      request.cancel! if request && !request.settled?
    end

    def submit(&build)
      request = yield
      error = submit_attempt(request)
      return request unless error

      resubmit(request, error, &build)
    end

    def resubmit(request, error)
      attempts = 1
      limit = [pool.pipeline_size, 1].max

      until attempts >= limit || stop_retrying?(request, error)
        request = yield
        error = submit_attempt(request)
        return request unless error

        attempts += 1
      end

      raise error if error.is_a?(NotDispatchedError)

      raise NotDispatchedError, error.message
    end

    def submit_attempt(request)
      pool.pipeline_driver.submit(request)
      nil
    rescue NotDispatchedError, ShutdownError => e
      e
    end

    def stop_retrying?(request, error)
      error.is_a?(ShutdownError) && (request.state != :new || request.settled?)
    end

    def shutdown(method_name)
      return unless @started

      assert_context!
      begin
        pool.public_send(method_name)
      ensure
        @started = false if pool.closing?
      end
    end

    def assert_usable!
      raise Error, 'client not started; call #start or use Client.open' unless @started

      assert_context!
    end

    def assert_context!
      return if Thread.current.equal?(@owner_thread) && Fiber.scheduler.equal?(@scheduler)

      raise Error, 'client is reactor-local and cannot be used from another thread/scheduler'
    end
  end
end
