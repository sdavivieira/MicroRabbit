using ClassLibrary1;
using MicroRabbit.Domain.Core.Bus;
using Microsoft.Extensions.DependencyInjection;

namespace MicroRabbit.Infra.IoC
{
    public class DependecyContainer
	{
        public static void RegisterServices(IServiceCollection services)
        {
            services.AddTransient<IIventBus, RabbitMQBus>();
        }
    }
}
