using System;
using MediatR;
using MicroRabbit.Banking.Application.Interfaces;
using MicroRabbit.Banking.Application.Services;
using MicroRabbit.Banking.Data.Context;
using MicroRabbit.Banking.Data.Repository;
using MicroRabbit.Banking.Domain.Commands;
using MicroRabbit.Banking.Domain.CommandsHandlers;
using MicroRabbit.Banking.Domain.Events;
using MicroRabbit.Banking.Domain.Interfaces;
using MicroRabbit.Domain.Core.Bus;
using MicroRabbit.Infra.Bus;
using MicroRabbit.Tranfer.Application.Interfaces;
using MicroRabbit.Tranfer.Application.Services;
using MicroRabbit.Transfer.Data.Context;
using MicroRabbit.Transfer.Data.Repository;
using MicroRabbit.Transfer.Domain.EventHandlers;
using MicroRabbit.Transfer.Domain.Interfaces;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace MicroRabbit.Infra.IoC
{
	public class DependencyContainer
	{
		public static void RegisterServices(IServiceCollection services, IConfiguration configuration)
		{
			services.AddDbContext<BankingDbContext>(options =>
			{
				options.UseSqlServer(
					configuration.GetConnectionString("BankingDbConnection"),
					b => b.MigrationsAssembly("MicroRabbit.Banking.Data")
				);
			});
			services.AddDbContext<TransferDbContext>(options =>
			{
				options.UseSqlServer(
					configuration.GetConnectionString("TransferDbConnection"),
					b => b.MigrationsAssembly("MicroRabbit.Transfer.Data")
				);
			});
			services.AddMediatR(cfg =>
			{
				cfg.RegisterServicesFromAssembly(typeof(TransferCommandHandler).Assembly);
			});
			//Domain Bus
			services.AddScoped<IEventBus, RabbitMQBus>(sp =>
			{
				var scopeFactory = sp.GetRequiredService<IServiceScopeFactory>();
				return new RabbitMQBus(sp.GetService<IMediator>(), scopeFactory);
			});

			////Subscriptions
			//services.AddTransient<TransferEventHandler>();

			////Domain Events
			services.AddTransient<MicroRabbit.Domain.Core.Bus.IEventHandler<MicroRabbit.Transfer.Domain.Events.TransferCreatedEvent>,
								  MicroRabbit.Transfer.Domain.EventHandlers.TransferEventHandler>();
			////Domain Banking Commands
			services.AddTransient<IRequestHandler<CreateTransferCommand, bool>, TransferCommandHandler>();

			////Application Services
			services.AddTransient<IAccountService, AccountService>();
			services.AddTransient<ITransferService, TransferService>();

			////Data
			services.AddTransient<IAccountRepository, AccountRepository>();
			services.AddTransient<ITransferRepository, TransferRepository>();
		}
	}
}