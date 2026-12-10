# frozen_string_literal: true

require 'pg'

require_relative 'session'

module PgPipeline
  class Transaction < Session
    def initialize(conn)
      super
      @open = false
      @savepoint_seq = 0
    end

    def open? = @open

    def run
      conn = connection!
      raise Error, 'transaction is already open' if @open

      conn.exec('BEGIN')
      @open = true
      begin
        result = yield self
        commit(conn)
        @open = false
        result
      rescue Exception
        rollback_quietly
        raise
      end
    end

    def savepoint(name = nil)
      conn = connection!
      raise Error, 'savepoint requires an open transaction' unless @open

      @savepoint_seq += 1
      ident = conn.quote_ident(name || "pgp_sp_#{@savepoint_seq}")
      conn.exec("SAVEPOINT #{ident}")
      begin
        result = yield self
        conn.exec("RELEASE SAVEPOINT #{ident}")
        result
      rescue Exception
        rollback_to_savepoint(ident)
        raise
      end
    end

    private

    def commit(conn)
      conn.exec('COMMIT')
    rescue PG::Error => e
      raise unless TransactionOps.indeterminate_commit_failure?(conn, e)

      raise IndeterminateCommitError.new(
        'COMMIT acknowledgement was not received; the transaction may have committed ' \
        "and must not be retried blindly (#{e.class}: #{e.message})"
      ), cause: e
    end

    def rollback_to_savepoint(ident)
      conn = @conn
      return unless conn

      conn.exec("ROLLBACK TO SAVEPOINT #{ident}")
      conn.exec("RELEASE SAVEPOINT #{ident}")
    rescue PG::Error
      nil
    end

    def rollback_quietly
      return unless @open

      @conn&.exec('ROLLBACK')
    rescue PG::Error
      nil
    ensure
      @open = false
    end
  end

  module TransactionOps
    module_function

    def indeterminate_commit_failure?(conn, error)
      return true if error.is_a?(PG::ConnectionBad)
      return false unless conn.respond_to?(:finished?) && conn.respond_to?(:status)
      return true if conn.finished?

      conn.status != PG::CONNECTION_OK
    rescue PG::Error
      true
    end
  end
end
