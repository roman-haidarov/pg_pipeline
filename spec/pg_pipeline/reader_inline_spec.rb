# frozen_string_literal: true

require "spec_helper"

RSpec.describe PgPipeline::ConnectionDriver do
  let(:driver_result) do
    Struct.new(:result_status, :error_message, :cleared) do
      def clear
        self.cleared = true
      end
    end
  end

  def dispatched_request
    PgPipeline::Request.build("SELECT 1", nil).tap do |value|
      value.queued!
      value.dispatched!
    end
  end

  def reader_driver(connection, inflight:, events: PgPipeline::Runtime::Queue.new)
    driver = PgPipeline::ConnectionDriver.allocate
    driver.instance_variable_set(:@conn, connection)
    driver.instance_variable_set(:@inflight, inflight)
    driver.instance_variable_set(:@max_in_flight, 8)
    driver.instance_variable_set(:@requests, PgPipeline::BoundedQueue.new(8))
    driver.instance_variable_set(:@events, events)
    driver.instance_variable_set(:@reader_rearm, PgPipeline::Runtime::Queue.new)
    driver.instance_variable_set(:@writer_commands, PgPipeline::Runtime::Queue.new)
    driver.instance_variable_set(:@running, true)
    driver.instance_variable_set(:@accepting, true)
    driver.instance_variable_set(:@draining, false)
    driver.instance_variable_set(:@needs_flush, false)
    driver.instance_variable_set(:@submitting, 0)
    driver.instance_variable_set(:@dispatching, nil)
    driver
  end

  describe "#read_inline" do
    it "consumes input and completes requests on the watcher without an owner event" do
      Async do
        req = dispatched_request
        tuples = driver_result.new(PG::PGRES_TUPLES_OK, nil, false)
        sync = driver_result.new(PG::PGRES_PIPELINE_SYNC, nil, false)
        connection = instance_double("PG::Connection")
        allow(connection).to receive(:consume_input)
        allow(connection).to receive(:is_busy).and_return(false, false)
        allow(connection).to receive(:sync_get_result).and_return(tuples, nil, sync)
        driver = reader_driver(connection, inflight: [req])

        expect(driver.__send__(:read_inline)).to be(true)

        expect(req.wait).to equal(tuples)
        expect(sync.cleared).to be(true)
        expect(driver.inflight).to be_empty
        expect(driver.readable_events).to eq(1)
        expect(driver.processing).to be(false)
        expect(driver.events).to be_empty
      end.wait
    end

    it "skips the readiness probe for the NULL that follows a query result" do
      Async do
        req = dispatched_request
        tuples = driver_result.new(PG::PGRES_TUPLES_OK, nil, false)
        connection = instance_double("PG::Connection")
        allow(connection).to receive(:is_busy).and_return(false, true)
        allow(connection).to receive(:sync_get_result).and_return(tuples, nil)
        driver = reader_driver(connection, inflight: [req])

        driver.__send__(:drain_results)

        expect(connection).to have_received(:is_busy).twice
        expect(connection).to have_received(:sync_get_result).twice
        expect(req.query_boundary_seen?).to be(true)
        expect(driver.inflight).to eq([req])
      end.wait
    end

    it "wakes the owner once a graceful drain has nothing left in flight" do
      Async do
        req = dispatched_request
        connection = instance_double("PG::Connection", consume_input: nil)
        allow(connection).to receive(:is_busy).and_return(false, false)
        allow(connection).to receive(:sync_get_result).and_return(
          driver_result.new(PG::PGRES_COMMAND_OK, nil, false),
          nil,
          driver_result.new(PG::PGRES_PIPELINE_SYNC, nil, false)
        )
        driver = reader_driver(connection, inflight: [req])
        driver.instance_variable_set(:@draining, true)

        driver.__send__(:read_inline)

        expect(driver.events.dequeue).to eq(:drained)
      end.wait
    end

    it "hands a failure to the owner instead of tearing down from the watcher" do
      Async do
        req = dispatched_request
        queued = PgPipeline::Request.build("SELECT 2", nil)
        connection = instance_double("PG::Connection")
        allow(connection).to receive(:consume_input).and_raise(PG::ConnectionBad, "socket gone")
        driver = reader_driver(connection, inflight: [req])
        driver.requests.enqueue(queued)
        queued.queued!

        expect(driver.__send__(:read_inline)).to be(false)

        expect(driver.accepting).to be(false)
        expect(driver.running).to be(true)
        expect(driver.fault).to be_a(PgPipeline::ConnectionLostError)
        expect(driver.fault.message).to include("socket gone")
        expect(driver.events.dequeue).to eq(:fault)
        expect(req.settled?).to be(false)
      end.wait
    end

    it "does nothing once the driver stopped while the watcher was parked" do
      connection = instance_double("PG::Connection")
      driver = reader_driver(connection, inflight: [])
      driver.instance_variable_set(:@running, false)

      expect(driver.__send__(:read_inline)).to be(false)
      expect(driver.readable_events).to eq(0)
    end
  end

  describe "#process_event with a pending fault" do
    it "closes the driver before acting on stale queued events" do
      Async do
        inflight = dispatched_request
        queued = PgPipeline::Request.build("SELECT 2", nil)
        connection = instance_double("PG::Connection", finished?: true)
        driver = reader_driver(connection, inflight: [inflight])
        driver.requests.enqueue(queued)
        queued.queued!
        driver.instance_variable_set(:@fault, PgPipeline::ConnectionLostError.new("driver crashed: boom"))

        expect(connection).not_to receive(:send_query_params)

        driver.__send__(:process_event, :requests)

        expect(driver.running).to be(false)
        expect { inflight.wait }.to raise_error(PgPipeline::IndeterminateResultError, /boom/)
        expect { queued.wait }.to raise_error(PgPipeline::NotDispatchedError, /boom/)
      end.wait
    end
  end

  describe "#reader_watcher" do
    it "falls back to an owner handoff while the owner holds the connection" do
      Async do |task|
        reader, writer = IO.pipe
        writer.write("x")
        events = PgPipeline::Runtime::Queue.new
        connection = instance_double("PG::Connection")
        driver = reader_driver(connection, inflight: [], events: events)
        driver.instance_variable_set(:@socket, reader)
        driver.instance_variable_set(:@processing, true)
        expect(connection).not_to receive(:consume_input)

        watcher = task.async { driver.__send__(:reader_watcher) }

        expect(events.dequeue).to eq(:readable)
        driver.instance_variable_set(:@running, false)
        driver.reader_rearm.enqueue(:stop)
        watcher.wait
      ensure
        reader&.close
        writer&.close
      end.wait
    end
  end
end
