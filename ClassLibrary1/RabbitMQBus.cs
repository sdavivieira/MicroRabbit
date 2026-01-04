using System.Text;
using MediatR;
using MicroRabbit.Domain.Core.Bus;
using MicroRabbit.Domain.Core.Commands;
using MicroRabbit.Domain.Core.Events;
using RabbitMQ.Client;
using Newtonsoft.Json;
using RabbitMQ.Client.Events;
namespace ClassLibrary1
{
    public sealed class RabbitMQBus : IIventBus
    {
        private readonly IMediator _mediator;
        private readonly Dictionary<string, List<Type>> _handlers;
        private readonly List<Type> _eventTypes;

        public RabbitMQBus(IMediator mediator)
        {
            _mediator = mediator;
            _handlers = new Dictionary<string, List<Type>>();
            _eventTypes = new List<Type>();
        }
        public Task SendCommand<T>(T command) where T : Command
        {
            return _mediator.Send(command);
        }

        public async void Publish<T>(T @event) where T : Event
        {
            var factory = new ConnectionFactory() { HostName = "localhost" };
            await using var connection = await factory.CreateConnectionAsync();
            await using var channel = await connection.CreateChannelAsync();

			await channel.QueueDeclareAsync(
			queue: "BasicTest",
			durable: false,
			exclusive: false,
			autoDelete: false,
			arguments: null
		    );

			var props = new BasicProperties
			{
				ContentType = "text/plain",
				DeliveryMode = DeliveryModes.Transient
			};

            var message = JsonConvert.SerializeObject(@event);
			var body = Encoding.UTF8.GetBytes(message);

			await channel.BasicPublishAsync(
				exchange: "",
				routingKey: "BasicTest",
				mandatory: false,
				basicProperties: props,
				body: body
			);
		}

		public void Subscribe<T, TH>()
	 where T : Event
	 where TH : IEventHandler<T>
		{
			var eventName = typeof(T).Name;

			if (!_eventTypes.Contains(typeof(T)))
				_eventTypes.Add(typeof(T));

			if (!_handlers.ContainsKey(eventName))
				_handlers.Add(eventName, new List<Type>());

			if (_handlers[eventName].Any(h => h == typeof(TH)))
				throw new ArgumentException(
					$"Handler {typeof(TH).Name} already is registred for {eventName}");

			_handlers[eventName].Add(typeof(TH));

			StartBasicConsume<T>();
		}

		private async void StartBasicConsume<T>() where T : Event
		{
			var factory = new ConnectionFactory() { HostName = "localhost" };
			await using var connection = await factory.CreateConnectionAsync();
			await using var channel = await connection.CreateChannelAsync();


			var eventName = typeof(T).Name;

			await channel.QueueDeclareAsync(
				queue: eventName,
				durable: false,
				exclusive: false,
				autoDelete: false,
				arguments: null
			);

			var consumer = new AsyncEventingBasicConsumer(channel);

			consumer.ReceivedAsync += Consumer_Received;

			await channel.BasicConsumeAsync(
				queue: eventName,
				autoAck: true,
				consumer: consumer
			);
		}

        private async Task Consumer_Received(object sender, BasicDeliverEventArgs e)
        {
			var eventName = e.RoutingKey;
			var message = Encoding.UTF8.GetString(e.Body.ToArray());

			try
			{
				await ProcessEvent(eventName, message).ConfigureAwait(false);
			}
			catch (Exception ex)
			{
			
			}
        }
    }
}
