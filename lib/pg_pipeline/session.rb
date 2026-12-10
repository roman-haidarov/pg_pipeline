# frozen_string_literal: true

require_relative 'errors'

module PgPipeline
  class Session
    EMPTY_PARAMS = [].freeze

    attr_reader :owner_fiber

    def initialize(conn)
      @conn = conn
      @active = true
      @owner_fiber = Fiber.current
    end

    def active? = @active

    def query(sql, params = EMPTY_PARAMS)
      connection!.exec_params(sql, params)
    end

    def exec(sql, params = nil)
      conn = connection!
      params.nil? ? conn.exec(sql) : conn.exec_params(sql, params)
    end

    def prepare(name, sql, param_types = nil)
      conn = connection!
      param_types ? conn.prepare(name, sql, param_types) : conn.prepare(name, sql)
    end

    def exec_prepared(name, params = EMPTY_PARAMS)
      connection!.exec_prepared(name, params)
    end

    private

    def close!
      @active = false
      @conn = nil
    end

    def connection!
      conn = @conn
      raise Error, 'session handle is no longer active' unless @active && conn
      return conn if Fiber.current.equal?(owner_fiber)

      raise Error, 'session handle is fiber-local and cannot be used from another fiber'
    end
  end
end
