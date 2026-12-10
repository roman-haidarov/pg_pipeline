# frozen_string_literal: true

require 'pg'

require_relative 'errors'
require_relative 'runtime'
require_relative 'bounded_queue'
require_relative 'server_caps'
require_relative 'request'

module PgPipeline
  class ConnectionDriver
    DEFAULT_MAX_PENDING = 256
    DEFAULT_MAX_IN_FLIGHT = 64

    attr_reader :conn, :caps, :max_pending, :max_in_flight, :type_maps,
                :socket, :requests, :events, :reader_rearm, :writer_commands,
                :inflight, :dispatching, :submitting, :accepting, :running,
                :draining, :needs_flush, :writer_armed, :request_event_pending,
                :owner_task, :reader_task, :writer_task, :processing, :fault

    def initialize(conn, max_pending: DEFAULT_MAX_PENDING, max_in_flight: DEFAULT_MAX_IN_FLIGHT,
                   type_maps: nil)
      @max_pending = DriverOps.positive_integer!(max_pending, :max_pending)
      @max_in_flight = DriverOps.positive_integer!(max_in_flight, :max_in_flight)

      @conn = conn
      @type_maps = type_maps
      @caps = ServerCaps.from_connection(conn)
      @caps.assert_supported!
      DriverOps.warn_flush_coupling_once(@caps)
      @requests = BoundedQueue.new(@max_pending)
      @events = Runtime::Queue.new
      @reader_rearm = Runtime::Queue.new
      @writer_commands = Runtime::Queue.new

      @accepting = @running = @draining = @needs_flush = @writer_armed = @request_event_pending = false
      @readable_events = @results_read = @units_completed = @flush_calls =
                                           @flush_incomplete = @dispatches = @leaked_watchers = @submitting = 0
      @socket = @owner_task = @reader_task = @writer_task = @dispatching = @processing = @fault = nil
      @inflight = []
    end

    def readable_events = @readable_events || 0
    def results_read = @results_read || 0
    def units_completed = @units_completed || 0
    def flush_calls = @flush_calls || 0
    def flush_incomplete = @flush_incomplete || 0
    def dispatches = @dispatches || 0
    def leaked_watchers = @leaked_watchers || 0

    def load = @requests.size + @inflight.size + @submitting + (@dispatching ? 1 : 0)
    def available? = @accepting && @running
    def dead? = !@running && !@accepting

    def start
      raise Error, 'driver already started' if @running
      raise Error, 'driver start requires an active Fiber scheduler' unless Fiber.scheduler

      conn = @conn
      conn.setnonblocking(true)
      conn.enter_pipeline_mode
      @socket = conn.socket_io
      @accepting = true
      @running = true
      start_tasks
      self
    rescue Exception
      @accepting = false
      @running = false
      teardown_watchers
      join_owner
      raise
    end

    def submit(request)
      raise ShutdownError, 'driver is not accepting work' unless @accepting
      raise ProtocolError, 'request must be new before submit' unless request.state == :new

      @submitting += 1
      begin
        @requests.enqueue(request)
        request.queued!
        notify_requests unless @request_event_pending
      ensure
        @submitting -= 1
        finish_submission if @submitting.zero? && @draining
      end

      request
    end

    def stats
      {
        available: available?,
        load: load,
        pending: @requests.size,
        in_flight: @inflight.size,
        submitting: @submitting,
        needs_flush: @needs_flush,
        fast_sync: caps.fast_sync?
      }.merge(counter_stats)
    end

    def health_check(timeout)
      return true unless available?

      probe = Request.build('SELECT 1', nil)
      submit(probe)
      Runtime.with_timeout(timeout) { probe.wait }
      true
    rescue Runtime::TimeoutError
      abort_timed_out_health_probe(probe)
    rescue QueryError, PipelineAbortedError, ShutdownError, NotDispatchedError
      true
    rescue ConnectionLostError, PG::Error
      false
    ensure
      probe.cancel! if probe && !probe.settled?
    end

    def graceful_close
      return unless @running

      @accepting = false
      @requests.close(ShutdownError.new('driver is closing'))
      events.enqueue(:close)
      join_owner
      nil
    end

    def abort!(error = ConnectionLostError.new('connection aborted'))
      return unless @running

      @accepting = false
      @requests.close(DriverOps.not_dispatched_error(error))
      events.enqueue([:abort, error])
      join_owner
      nil
    end

    private

    def counter_stats
      units = units_completed
      readable = readable_events
      {
        readable_events: readable,
        results_read: results_read,
        units_completed: units,
        flush_calls: flush_calls,
        flush_incomplete: flush_incomplete,
        dispatches: dispatches,
        units_per_readable: DriverOps.ratio(units, readable),
        results_per_readable: DriverOps.ratio(results_read, readable),
        flush_calls_per_unit: DriverOps.ratio(flush_calls, units),
        leaked_watchers: leaked_watchers
      }
    end

    def start_tasks
      @reader_task = Runtime.spawn(name: :reader) { reader_watcher }
      @writer_task = Runtime.spawn(name: :writer) { writer_watcher }
      @owner_task = Runtime.spawn(name: :owner) { owner_loop }
    end

    def finish_submission
      return unless @draining && @running && @submitting.zero?

      events.enqueue(:submission_finished)
    end

    def abort_timed_out_health_probe(probe)
      return true if probe.settled? || !@running
      return true unless exclusive_health_probe?(probe)

      abort!(ConnectionLostError.new('idle health check timed out'))
      false
    end

    def exclusive_health_probe?(probe)
      inflight = @inflight
      @accepting &&
        @dispatching.nil? &&
        @submitting.zero? &&
        @requests.empty? &&
        inflight.length == 1 &&
        inflight.first.equal?(probe)
    end

    def owner_loop
      while @running
        event = events.dequeue
        break if event.nil?

        @processing = true
        begin
          process_event(event)
        ensure
          @processing = false
        end
      end
    rescue StandardError => e
      fatal_close(ConnectionLostError.new("driver crashed: #{e.class}: #{e.message}"))
    ensure
      fatal_close(ShutdownError.new('driver owner stopped before shutdown completed')) if @running
    end

    def process_event(event)
      return fatal_close(@fault) if @fault

      input_changed = handle_event(event)
      return if input_changed == :stopped

      drain_results if input_changed
      pump_requests if @running
      finish_graceful_close if @running && @draining && drained?
    end

    def handle_event(event)
      case event
      when :requests
        @request_event_pending = false
      when :readable
        return handle_readable_event
      when :writable
        @writer_armed = false
        flush_output
      when :close
        @draining = true
      when Array
        tag, payload = event
        return abort_event(tag, payload)
      end

      false
    end

    def handle_readable_event
      @readable_events = readable_events + 1
      read_available
      true
    ensure
      reader_rearm.enqueue(:rearm) if @running
    end

    def abort_event(tag, payload)
      return false unless tag == :abort

      fatal_close(payload)
      :stopped
    end

    def notify_requests
      return if @request_event_pending
      return unless @running

      @request_event_pending = true
      events.enqueue(:requests)
    end

    def pump_requests
      inflight = @inflight
      requests = @requests
      room = max_in_flight - inflight.size
      return if room <= 0 || requests.empty?

      dispatched = 0
      begin
        while room > 0
          request = requests.dequeue_nowait
          break unless request
          next if request.cancelled?

          if dispatch_request(request)
            dispatched += 1
            room -= 1
          end
        end
      ensure
        @dispatches = dispatches + dispatched if dispatched > 0
      end

      flush_output if dispatched > 0 && !@needs_flush
    end

    def dispatch_request(request)
      @dispatching = request
      return false unless send_unit(request)

      request.dispatched!
      @inflight << request
      @dispatching = nil
      true
    ensure
      @dispatching = nil if request&.settled?
    end

    def send_unit(request)
      return false unless send_request(request)

      place_sync
      true
    end

    def send_request(request)
      send_command(request)
      true
    rescue PG::UnableToSend => e
      reject_send_error(request, e, recoverable: reusable_after_send_rejection?)
    rescue PG::Error => e
      reject_send_error(request, e)
    rescue ProtocolError
      raise
    rescue StandardError => e
      request.reject!(e)
      false
    end

    def send_command(request)
      conn = @conn
      case request.operation
      when :query
        conn.send_query_params(request.sql, request.params)
      when :prepared_query
        conn.send_query_prepared(request.statement_name, request.params)
      when :prepare
        send_prepare(request)
      else
        raise ProtocolError, "unsupported request operation #{request.operation.inspect}"
      end
    end

    def send_prepare(request)
      param_types = request.param_types
      if param_types.nil?
        @conn.send_prepare(request.statement_name, request.sql)
      else
        @conn.send_prepare(request.statement_name, request.sql, param_types)
      end
    end

    def place_sync
      caps.place_sync(@conn)
    rescue PG::Error => e
      raise ConnectionLostError, "dispatch Sync failed: #{e.class}: #{e.message}"
    end

    def reject_send_error(request, error, recoverable: false)
      @dispatching = nil
      request.reject!(NotDispatchedError.new("query was rejected before libpq accepted it: #{error.class}: #{error.message}"))
      return false if recoverable

      raise ConnectionLostError, "dispatch failed: #{error.class}: #{error.message}"
    end

    def reusable_after_send_rejection?
      conn = @conn
      !conn.finished? && conn.status == PG::CONNECTION_OK && conn.pipeline_status != PG::PQ_PIPELINE_OFF
    rescue PG::Error
      false
    end

    def flush_output
      return unless @running

      @flush_calls = flush_calls + 1
      if @conn.sync_flush
        @needs_flush = false
      else
        @needs_flush = true
        @flush_incomplete = flush_incomplete + 1
        arm_writer
      end
    rescue PG::Error => e
      raise ConnectionLostError, "flush failed: #{e.class}: #{e.message}"
    end

    def arm_writer
      return if @writer_armed
      return unless @running

      @writer_armed = true
      writer_commands.enqueue(:wait_writable)
    end

    def read_available
      @conn.consume_input
    rescue PG::Error => e
      raise ConnectionLostError, "read failed: #{e.class}: #{e.message}"
    end

    def drain_results
      conn = @conn
      inflight = @inflight
      read = 0
      completed = 0
      input_needed = true

      begin
        until inflight.empty?
          break if input_needed && conn.is_busy

          result = conn.sync_get_result
          read += 1
          request = inflight.first

          if result.nil?
            request.query_boundary!
            input_needed = true
          elsif (status = result.result_status) == PG::PGRES_PIPELINE_SYNC
            result.clear
            inflight.shift
            completed += 1
            request.finish!
            input_needed = true
          else
            handle_pipeline_status(request, result, status)
            input_needed = false
          end
        end
      ensure
        @results_read = results_read + read if read > 0
        @units_completed = units_completed + completed if completed > 0
      end
    end

    def handle_pipeline_status(request, result, status)
      case status
      when PG::PGRES_TUPLES_OK
        accept_tuples_ok(request, result)
      when PG::PGRES_COMMAND_OK, PG::PGRES_EMPTY_QUERY
        ensure_before_query_boundary!(request, status)
        request.accept_result(result)
      when PG::PGRES_FATAL_ERROR
        ensure_before_query_boundary!(request, status)
        request.record_error!(DriverOps.query_error(result), result: result)
      when PG::PGRES_PIPELINE_ABORTED
        ensure_before_query_boundary!(request, status)
        RequestOps.clear_result(result)
        request.record_error!(PipelineAbortedError.new('pipeline unit aborted'))
      when PG::PGRES_BAD_RESPONSE
        reject_pipeline_status!(result, 'server response was not understood')
      when PG::PGRES_COPY_IN, PG::PGRES_COPY_OUT, PG::PGRES_COPY_BOTH
        reject_pipeline_status!(result, 'COPY is not supported on the multiplexed pipeline')
      else
        reject_pipeline_status!(result, "unexpected pipeline result status #{status}")
      end
    end

    def accept_tuples_ok(request, result)
      ensure_before_query_boundary!(request, PG::PGRES_TUPLES_OK)
      begin
        apply_type_map(request, result) if request.type_map
        request.accept_result(result)
      rescue StandardError => e
        detail = e.message
        message = e.is_a?(Error) ? detail : "typed result mapping failed: #{e.class}: #{detail}"
        request.record_error!(QueryError.new(message, cause_result: result), result: result)
      end
    end

    def apply_type_map(request, result)
      maps = type_maps
      raise Error, 'typed statement has no type-map registry' unless maps

      maps.apply!(request, result, @conn)
    end

    def reject_pipeline_status!(result, message)
      RequestOps.clear_result(result)
      raise ProtocolError, message
    end

    def ensure_before_query_boundary!(request, status)
      return unless request.query_boundary_seen?

      raise ProtocolError, "result status #{status} arrived after query boundary"
    end

    def drained?
      @submitting.zero? && @requests.empty? && @inflight.empty? && !@needs_flush && @dispatching.nil?
    end

    def finish_graceful_close
      @accepting = false
      @running = false
      @conn.exit_pipeline_mode
    rescue PG::Error => e
      fail_all(ConnectionLostError.new("failed to exit pipeline mode: #{e.message}"))
    ensure
      teardown_watchers
    end

    def fatal_close(error)
      return unless @running || @accepting

      @accepting = false
      @running = false
      @requests.close(DriverOps.not_dispatched_error(error))
      fail_all(error)
      teardown_watchers
    end

    def fail_all(error)
      uncertain = []
      uncertain << @dispatching if @dispatching
      uncertain.concat(@inflight)
      queued = @requests.drain

      reject_requests(uncertain.uniq) { DriverOps.indeterminate_error(error) }
      reject_requests(queued) { DriverOps.not_dispatched_error(error) }
      @dispatching = nil
      @inflight.clear
    end

    def reject_requests(requests)
      requests.each { |request| request.reject!(yield) unless request.settled? }
    end

    def wait_socket_readable(timeout)
      loop do
        return false unless @running
        return true if @socket.wait_readable(timeout)
      end
    end

    def wait_socket_writable(timeout)
      loop do
        return false unless @running
        return true if @socket.wait_writable(timeout)
      end
    end

    def reader_watcher
      timeout = DriverOps.watcher_wait_timeout

      while @running
        break unless wait_socket_readable(timeout)
        break unless @processing ? hand_off_readable : read_inline
      end
    rescue StandardError => e
      events.enqueue([:abort, ConnectionLostError.new("reader watcher failed: #{e.class}: #{e.message}")]) if @running
    end

    def hand_off_readable
      events.enqueue(:readable)
      reader_rearm.dequeue == :rearm && @running
    end

    def read_inline
      return false unless @running

      @processing = true
      begin
        @readable_events = readable_events + 1
        read_available
        drain_results
        pump_requests if @running
      ensure
        @processing = false
      end
      events.enqueue(:drained) if @draining && drained?
      true
    rescue StandardError => e
      raise_fault(ConnectionLostError.new("driver crashed: #{e.class}: #{e.message}"))
      false
    end

    def raise_fault(error)
      return unless @running

      @fault ||= error
      @accepting = false
      events.enqueue(:fault)
    end

    def writer_watcher
      timeout = DriverOps.watcher_wait_timeout

      while @running
        command = writer_commands.dequeue
        break unless command == :wait_writable && @running
        break unless wait_socket_writable(timeout)

        events.enqueue(:writable) if @running
      end
    rescue StandardError => e
      events.enqueue([:abort, ConnectionLostError.new("writer watcher failed: #{e.class}: #{e.message}")]) if @running
    end

    def teardown_watchers
      tasks = [@reader_task, @writer_task].compact
      @reader_task = @writer_task = nil
      close_wait_points
      begin
        @socket&.close
      rescue StandardError
        nil
      end
      stop_tasks(tasks)
      tasks.each { |task| join_task(task, DriverOps::WATCHER_JOIN_TIMEOUT) }
      @socket = nil
      close_conn
      nil
    end

    def close_wait_points
      [reader_rearm, writer_commands, events].each do |queue|
        queue&.close
      rescue StandardError
        nil
      end
    end

    def stop_tasks(tasks)
      tasks.each do |task|
        task.stop
      rescue Runtime::Cancel, StandardError
        nil
      end
    end

    def join_owner
      owner = @owner_task
      return if owner.nil? || Fiber.current.equal?(owner.fiber)

      join_task(owner, DriverOps::OWNER_JOIN_TIMEOUT)
    end

    def join_task(task, timeout)
      task.wait(timeout)
      nil
    rescue Runtime::TimeoutError
      @leaked_watchers = leaked_watchers + 1
      warn_leaked_task(task, timeout)
    rescue Runtime::Cancel, StandardError
      nil
    end

    def warn_leaked_task(task, timeout)
      return if ENV['PG_PIPELINE_SILENCE_WARNINGS']

      warn(
        "pg_pipeline: task #{task.name.inspect} did not exit within " \
        "#{timeout}s and has been leaked (total #{leaked_watchers}). " \
        'Closing the socket and, on schedulers without #fiber_interrupt, the ' \
        "#{DriverOps::WATCHER_POLL_INTERVAL}s watcher poll did not release the fiber in time."
      )
      nil
    end

    def close_conn
      conn = @conn
      conn.close unless conn.finished?
    rescue StandardError
      nil
    end
  end

  module DriverOps
    module_function

    WATCHER_JOIN_TIMEOUT = 2.0
    OWNER_JOIN_TIMEOUT = 5.0
    WATCHER_POLL_INTERVAL = 0.25

    def ratio(numerator, denominator)
      return 0.0 if denominator.zero?

      (numerator.to_f / denominator).round(3)
    end

    def warn_flush_coupling_once(caps)
      return if @flush_coupling_warned
      return if caps.fast_sync?
      return if ENV['PG_PIPELINE_SILENCE_WARNINGS']

      @flush_coupling_warned = true
      warn(
        "pg_pipeline: libpq #{caps.libpq_version} couples pipeline Sync with flush " \
        '(no PQsendPipelineSync). Queries still pipeline and still amortise RTT, but ' \
        'one flush per unit caps local throughput; libpq >= 17 is recommended for ' \
        'maximum throughput. Set PG_PIPELINE_SILENCE_WARNINGS=1 to silence this.'
      )
    end

    def positive_integer!(value, name)
      integer = Integer(value)
      raise ArgumentError, "#{name} must be >= 1" if integer < 1

      integer
    rescue ArgumentError, TypeError
      raise ArgumentError, "#{name} must be an integer >= 1"
    end

    def watcher_wait_timeout
      return nil if Fiber.scheduler&.respond_to?(:fiber_interrupt)

      WATCHER_POLL_INTERVAL
    end

    def query_error(result)
      message = result.error_message.to_s.strip
      message = 'query failed' if message.empty?
      QueryError.new(message, cause_result: result)
    end

    def not_dispatched_error(error)
      return error if error.is_a?(NotDispatchedError)

      NotDispatchedError.new("#{error.message}; request was not dispatched")
    end

    def indeterminate_error(error)
      return error if error.is_a?(IndeterminateResultError)

      IndeterminateResultError.new(
        "#{error.message}; request was dispatched but its Sync was not observed, " \
        'so execution/commit outcome is indeterminate'
      )
    end
  end
end
