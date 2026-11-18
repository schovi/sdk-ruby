# frozen_string_literal: true

require 'opentelemetry/sdk'
require 'temporalio/contrib/open_telemetry'
require 'temporalio/internal/worker/nexus_worker'
require 'temporalio/nexus'
require 'test'

class WorkerNexusHooksTest < Test
  class RecordingInterceptor
    include Temporalio::Worker::Interceptor::Nexus

    def initialize(name, events)
      @name = name
      @events = events
    end

    def intercept_nexus(next_interceptor)
      Inbound.new(next_interceptor, @name, @events)
    end

    class Inbound < Temporalio::Worker::Interceptor::Nexus::Inbound
      def initialize(next_interceptor, name, events)
        super(next_interceptor)
        @name = name
        @events = events
      end

      def start_operation(input)
        @events << [@name, :enter, :start_operation]
        super
      ensure
        @events << [@name, :exit, :start_operation]
      end

      def cancel_operation(input)
        @events << [@name, :enter, :cancel_operation]
        super
      ensure
        @events << [@name, :exit, :cancel_operation]
      end
    end
  end

  class Handler < NexusRPC::OperationHandler
    attr_accessor :error
    attr_reader :received

    def start(context, input)
      @received = [context, input]
      raise error if error

      NexusRPC::StartOperationResultSync.new(input)
    end

    def cancel(context, token)
      @received = [context, token]
      raise error if error

      nil
    end
  end

  def dispatcher(handler, interceptors)
    service = NexusRPC::ServiceHandler.new(
      definition: NexusRPC::ServiceDefinition.new(
        name: 'echo', operations: [NexusRPC::OperationDefinition.new(name: 'echo')]
      ), handlers: { 'echo' => handler }
    )
    worker = Struct.new(:options, :client).new(
      Struct.new(:nexus_services, :interceptors).new([service], interceptors),
      Struct.new(:data_converter).new(Temporalio::Converters::DataConverter.default)
    )
    SigApplicator.suppress_errors { Temporalio::Internal::Worker::NexusWorker.new(worker) }
  end

  def request(method, headers = {})
    arguments = { service: 'echo', operation: 'echo' }
    operation = if method == :start_operation
                  Temporalio::Api::Nexus::V1::StartOperationRequest.new(
                    **arguments, payload: Temporalio::Converters::DataConverter.default.to_payload('result')
                  )
                else
                  Temporalio::Api::Nexus::V1::CancelOperationRequest.new(**arguments, operation_token: 'token')
                end
    Temporalio::Api::Nexus::V1::Request.new(method => operation, :header => headers)
  end

  def test_chain_order_results_and_exception_identity
    %i[start_operation cancel_operation].each do |method|
      events = []
      handler = Handler.new
      worker = dispatcher(handler, %w[first second].map { |name| RecordingInterceptor.new(name, events) })
      response = worker.dispatch(request(method))
      if method == :start_operation
        assert_equal 'result', Temporalio::Converters::DataConverter.default.from_payload(response.start_operation.sync_success.payload)
      else
        assert response.cancel_operation
        assert_equal 'token', handler.received.last
      end
      expected = [['first', :enter, method], ['second', :enter, method],
                  ['second', :exit, method], ['first', :exit, method]]
      assert_equal expected, events
      events.clear
      handler.error = RuntimeError.new('handler failure')
      assert_same handler.error, assert_raises(RuntimeError) { worker.dispatch(request(method)) }
      assert_equal expected, events
    end
  end

  def test_exported_spans_parent_attributes_and_errors
    exporter = OpenTelemetry::SDK::Trace::Export::InMemorySpanExporter.new
    provider = OpenTelemetry::SDK::Trace::TracerProvider.new
    provider.add_span_processor(OpenTelemetry::SDK::Trace::Export::SimpleSpanProcessor.new(exporter))
    tracer = provider.tracer('nexus-test')
    interceptor = Temporalio::Contrib::OpenTelemetry::TracingInterceptor.new(tracer)
    handler = Handler.new
    worker = dispatcher(handler, [interceptor])
    tracer.in_span('parent') do |parent|
      headers = {}
      interceptor._propagator.inject(headers)
      %i[start_operation cancel_operation].each do |method|
        [nil, RuntimeError.new('traced failure')].each do |error|
          handler.error = error
          context = OpenTelemetry::Context.current
          if error
            assert_same error, assert_raises(RuntimeError) { worker.dispatch(request(method, headers)) }
          else
            worker.dispatch(request(method, headers))
          end
          assert_same context, OpenTelemetry::Context.current
          span = exporter.finished_spans.last
          prefix = method == :start_operation ? 'RunStartNexusOperation' : 'RunCancelNexusOperation'
          assert_equal "#{prefix}:echo/echo", span.name
          assert_equal parent.context.span_id, span.parent_span_id
          assert_equal parent.context.trace_id, span.trace_id
          assert_equal :server, span.kind
          assert_equal({ 'temporalNexusService' => 'echo', 'temporalNexusOperation' => 'echo' }, span.attributes)
          assert_equal error.nil?, span.status.ok?
          next unless error

          assert_equal 'traced failure', span.events.find { |event|
            event.name == 'exception'
          }.attributes['exception.message']
        end
      end
    end
  ensure
    provider&.shutdown
  end
end
