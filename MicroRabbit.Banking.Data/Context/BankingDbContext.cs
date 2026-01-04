using Microsoft.EntityFrameworkCore;
using MicroRabbit.Banking.Domain.Models;

namespace MicroRabbit.Banking.Data.Context
{
	public class BankingDbContext : DbContext
	{
		public BankingDbContext(DbContextOptions<BankingDbContext> options)
			: base(options)
		{
		}

		public DbSet<Account> Accounts { get; set; }

		protected override void OnModelCreating(ModelBuilder modelBuilder)
		{
			modelBuilder.Entity<Account>(entity =>
			{
				entity.HasKey(e => e.Id);

				entity.Property(e => e.AccountType)
					  .IsRequired()
					  .HasMaxLength(50);

				entity.Property(e => e.AccountBalance)
					  .HasPrecision(18, 2);
			});

			base.OnModelCreating(modelBuilder);
		}
	}
}
