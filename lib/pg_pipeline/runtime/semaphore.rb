# frozen_string_literal: true

module PgPipeline
  module Runtime
    class Semaphore
      def initialize(limit)
        @limit = Integer(limit)
        raise ArgumentError, 'limit must be >= 0' if @limit.negative?

        @available = @limit
        @waiting = {}
      end

      def acquire
        wait
        return @available unless block_given?

        begin
          yield
        ensure
          release
        end
      end

      def release
        while (entry = @waiting.shift)
          node = entry.first
          node.grant!
          return @available if node.resume
        end

        @available += 1
        @available
      end

      private

      def wait
        return (@available -= 1) if @available.positive?

        task = Runtime.current_task
        node = FiberNode.new(Fiber.current, self)
        @waiting[node] = true
        task&.enter_block(node.waiter)

        begin
          until node.granted?
            node.suspend
            abandon_wait!(node, task) if task&.cancelled?
          end
          abandon_wait!(node, task) if task&.cancelled?
        ensure
          task&.exit_block
          @waiting.delete(node) unless node.granted?
        end
      end

      def abandon_wait!(node, task)
        node.granted? ? release : @waiting.delete(node)
        task.raise_if_cancelled!
      end

      class FiberNode
        attr_reader :waiter

        def initialize(fiber, blocker)
          @fiber = fiber
          @blocker = blocker
          @granted = false
          @scheduler = Fiber.scheduler
          @waiter = { fiber: fiber, scheduler: @scheduler, ready: false, blocker: blocker, queued: true }
        end

        def granted? = @granted

        def grant!
          @granted = true
          @waiter[:ready] = true
          @waiter[:queued] = false
          self
        end

        def suspend
          scheduler.block(blocker, nil)
        end

        def resume
          return false unless fiber.alive?

          scheduler.unblock(blocker, fiber)
          true
        end

        private

        attr_reader :fiber, :blocker, :scheduler
      end

      private_constant :FiberNode
    end
  end
end
