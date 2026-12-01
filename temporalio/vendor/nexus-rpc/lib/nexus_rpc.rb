# frozen_string_literal: true

require 'uri'

module NexusRPC
  VERSION = '0.1.0'

  module Validation
    def self.nonempty_string(value)
      raise ArgumentError, 'Expected a nonempty string' unless value.is_a?(String) && !value.empty?

      value.dup.freeze
    end
  end
  private_constant :Validation

  class HandlerError < StandardError
    TYPES = %i[bad_request unauthenticated unauthorized not_found resource_exhausted not_implemented
               unavailable internal upstream_timeout request_timeout conflict].freeze
    attr_reader :type, :retry_behavior

    def initialize(type, message, retry_behavior: :unspecified)
      unless TYPES.include?(type) || (type.is_a?(String) && !type.empty?)
        raise ArgumentError, 'Expected a known symbol or nonempty wire error type'
      end
      unless %i[unspecified retryable non_retryable].include?(retry_behavior)
        raise ArgumentError, 'Unknown retry behavior'
      end

      @type = type.is_a?(String) ? type.dup.freeze : type
      @retry_behavior = retry_behavior
      super(message)
    end
  end

  class OperationError < StandardError
    attr_reader :state

    def initialize(message, state: :failed)
      raise ArgumentError, 'Expected failed or canceled' unless %i[failed canceled].include?(state)

      @state = state
      super(message)
    end
  end

  module OperationToken
    def self.validate(token)
      Validation.nonempty_string(token)
    end
  end

  class Link
    attr_reader :url, :type

    def initialize(url:, type:)
      @url = Validation.nonempty_string(url)
      @type = Validation.nonempty_string(type)
      raise ArgumentError, 'Link URL must be absolute' unless URI.parse(@url).absolute?

      freeze
    rescue URI::InvalidURIError
      raise ArgumentError, 'Link URL must be a valid absolute URL'
    end
  end

  class OperationDefinition
    attr_reader :name, :input_type, :output_type

    def initialize(name:, input_type: Object, output_type: Object)
      @name = Validation.nonempty_string(name)
      @input_type = input_type
      @output_type = output_type
      freeze
    end
  end

  class ServiceDefinition
    attr_reader :name, :operations

    def initialize(name:, operations:)
      @name = Validation.nonempty_string(name)
      @operations = operations.each_with_object({}) do |operation, result|
        raise ArgumentError, 'Expected OperationDefinition' unless operation.is_a?(OperationDefinition)
        raise ArgumentError, 'Duplicate operation name' if result.key?(operation.name)

        result[operation.name] = operation
      end.freeze
      freeze
    end
  end

  class OperationContext
    attr_reader :service, :operation, :headers, :request_deadline, :task_cancellation

    def initialize(service:, operation:, headers: {}, request_deadline: nil, task_cancellation: nil)
      @service = service
      @operation = operation
      @headers = headers.dup.freeze
      @request_deadline = request_deadline
      @task_cancellation = task_cancellation
    end
  end

  class StartOperationContext < OperationContext
    attr_reader :request_id, :callback_url, :callback_headers, :inbound_links, :outbound_links

    def initialize(request_id:, callback_url: nil, callback_headers: {}, inbound_links: [], **)
      super(**)
      @request_id = request_id
      @callback_url = callback_url
      @callback_headers = callback_headers.dup.freeze
      @inbound_links = inbound_links.dup.freeze
      @outbound_links = []
    end
  end

  class CancelOperationContext < OperationContext; end

  class StartOperationResultSync
    attr_reader :value

    def initialize(value)
      @value = value
      freeze
    end

    def async? = false
  end

  class StartOperationResultAsync
    attr_reader :token

    def initialize(token)
      @token = OperationToken.validate(token)
      freeze
    end

    def async? = true
  end

  class OperationHandler
    def start(_context, _input)
      raise HandlerError.new(:not_implemented, 'Start is not implemented')
    end

    def cancel(_context, _token)
      raise HandlerError.new(:not_implemented, 'Cancel is not implemented')
    end
  end

  class SyncOperationHandler < OperationHandler
    def initialize(&block)
      super()
      raise ArgumentError, 'Expected a block' unless block

      @block = block
    end

    def start(context, input)
      StartOperationResultSync.new(@block.call(context, input))
    end
  end

  class ServiceHandler
    attr_reader :definition

    def initialize(definition:, handlers:)
      @definition = definition
      normalized_handlers = handlers.transform_keys(&:to_s)
      raise ArgumentError, 'Duplicate handler name' unless normalized_handlers.size == handlers.size

      handlers = normalized_handlers
      raise ArgumentError, 'Handlers must match operations' unless handlers.keys.sort == definition.operations.keys.sort

      handlers.each_value do |handler|
        unless handler.respond_to?(:start) && handler.respond_to?(:cancel)
          raise ArgumentError, 'Expected start and cancel methods'
        end
      end
      @handlers = handlers.dup.freeze
    end

    def operation_handler(name)
      @handlers.fetch(name) { raise HandlerError.new(:not_found, "Unknown operation: #{name}") }
    end
  end
end
