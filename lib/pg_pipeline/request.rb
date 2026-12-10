# frozen_string_literal: true

require_relative 'errors'

module PgPipeline
  class Request
    attr_reader :sql, :params, :state, :cancelled, :settled, :result_seen, :query_boundary_seen,
                :result, :error, :waiter, :waiter_scheduler, :type_map

    class << self
      def build(sql, params)
        request = allocate
        request.__send__(:init_query, sql, params)
        request
      end

      def prepare(statement) = PrepareRequest.new(statement)

      def prepared_query(statement, params: nil)
        PreparedQueryRequest.build(statement, params)
      end
    end

    def initialize(sql:, params: nil)
      @sql = RequestOps.snapshot_sql(sql)
      @params = RequestOps.snapshot_params(params)
      @state = :new
      @cancelled = false
      @settled = false
      @result_seen = false
      @query_boundary_seen = false
      @result = nil
      @error = nil
      @waiter = nil
      @waiter_scheduler = nil
      @type_map = nil
    end

    def operation = :query

    def queued!
      state = @state
      raise ProtocolError, "invalid request transition #{state.inspect} -> :queued" unless state == :new

      @state = :queued
    end

    def dispatched!
      state = @state
      raise ProtocolError, "invalid request transition #{state.inspect} -> :dispatched" unless state == :queued

      @state = :dispatched
    end

    def accept_result(result)
      assert_result_slot!
      @result_seen = true
      if @cancelled
        RequestOps.clear_result(result)
      else
        @result = result
      end
    end

    def record_error!(error, result: nil)
      assert_result_slot!
      @result_seen = true
      if @cancelled
        RequestOps.clear_result(result)
      else
        @error ||= error
      end
    end

    def query_boundary!
      raise ProtocolError, 'query boundary before query result' unless @result_seen
      raise ProtocolError, 'duplicate query boundary' if @query_boundary_seen

      @query_boundary_seen = true
    end

    def finish!
      raise ProtocolError, 'sync arrived before query boundary' unless @query_boundary_seen
      return if @settled

      settle!
    end

    def reject!(error)
      return if @settled

      RequestOps.clear_result(@result)
      @result = nil
      @error ||= error
      settle!
    end

    def cancel!
      return if @cancelled

      @cancelled = true
      RequestOps.clear_result(@result)
      @result = nil
      error = @error
      error.clear_result! if error.respond_to?(:clear_result!)
    end

    def bind_type_map(map)
      @type_map = map
    end

    def wait
      park unless @settled
      error = @error
      raise error if error

      @result
    end

    def query_boundary_seen? = @query_boundary_seen
    def cancelled? = @cancelled
    def settled? = @settled

    private

    def assert_result_slot!
      raise ProtocolError, 'result arrived after query boundary' if @query_boundary_seen
      raise ProtocolError, 'multiple results for one pipeline unit' if @result_seen
    end

    def settle!
      @settled = true
      @state = :done
      waiter = @waiter
      return unless waiter

      scheduler = @waiter_scheduler
      @waiter = nil
      @waiter_scheduler = nil
      scheduler.unblock(self, waiter) unless @cancelled
    end

    def park
      raise ProtocolError, 'request already has a waiter' if @waiter

      scheduler = Fiber.scheduler
      raise Error, 'request wait requires an active Fiber scheduler' unless scheduler

      waiter = Fiber.current
      @waiter = waiter
      @waiter_scheduler = scheduler
      scheduler.block(self, nil) until @settled
    ensure
      if waiter && @waiter.equal?(waiter)
        @waiter = nil
        @waiter_scheduler = nil
      end
    end

    def init_query(sql, params)
      @sql = RequestOps.snapshot_sql(sql)
      @params = RequestOps.snapshot_params(params)
      @state = :new
      @cancelled = false
      @settled = false
      @result_seen = false
      @query_boundary_seen = false
      @result = nil
      @error = nil
      @waiter = nil
      @waiter_scheduler = nil
      @type_map = nil
      self
    end
  end

  class PrepareRequest < Request
    attr_reader :statement_name, :param_types

    def initialize(statement)
      super(sql: statement.sql)
      @statement_name = RequestOps.snapshot_name(statement.physical_name)
      @param_types = RequestOps.snapshot_param_types(statement.param_types)
    end

    def operation = :prepare
  end

  class PreparedQueryRequest < Request
    attr_reader :statement_name

    def initialize(statement, params: nil)
      super(sql: statement.sql, params: params)
      @statement_name = RequestOps.snapshot_name(statement.physical_name)
    end

    def self.build(statement, params)
      request = allocate
      request.__send__(:init_prepared, statement, params)
      request
    end

    def operation = :prepared_query

    private

    def init_prepared(statement, params)
      init_query(statement.sql, params)
      @statement_name = RequestOps.snapshot_name(statement.physical_name)
      self
    end
  end

  module RequestOps
    module_function

    def snapshot_sql(sql)
      value = sql.to_s
      value.frozen? ? value : value.dup.freeze
    end

    EMPTY_PARAMS = [].freeze

    def snapshot_params(params)
      return EMPTY_PARAMS if params.nil?
      raise ArgumentError, 'params must be an Array' unless params.is_a?(Array)
      return EMPTY_PARAMS if params.empty?

      return params if params.frozen? && immutable_values?(params)

      params.map { |value| snapshot_value(value) }.freeze
    end

    def immutable_values?(values)
      index = 0
      size = values.size
      while index < size
        value = values[index]
        case value
        when Integer, Float, Symbol, NilClass, TrueClass, FalseClass
          nil
        when String
          return false unless value.frozen?
        else
          return false
        end
        index += 1
      end
      true
    end

    def snapshot_value(value)
      case value
      when String
        value.frozen? ? value : value.dup.freeze
      when Hash
        value.each_with_object({}) do |(key, item), copy|
          copy[key] = item.is_a?(String) && !item.frozen? ? item.dup.freeze : item
        end.freeze
      else
        value
      end
    end

    def snapshot_name(name)
      value = name.to_s
      raise ArgumentError, 'statement_name must not be empty' if value.empty?

      value.frozen? ? value : value.dup.freeze
    end

    def snapshot_param_types(param_types)
      return nil if param_types.nil?
      raise ArgumentError, 'param_types must be an Array or nil' unless param_types.is_a?(Array)

      param_types.map { |oid| oid.nil? ? nil : Integer(oid) }.freeze
    rescue ArgumentError, TypeError
      raise ArgumentError, 'param_types must contain only integer OIDs or nil'
    end

    def clear_result(result)
      result.clear if result.respond_to?(:clear)
    end
  end
end
