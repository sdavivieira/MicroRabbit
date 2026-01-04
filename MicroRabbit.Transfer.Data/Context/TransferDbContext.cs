using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using MicroRabbit.Transfer.Domain.Models;
using Microsoft.EntityFrameworkCore;

namespace MicroRabbit.Transfer.Data.Context
{
    public class TransferDbContext : DbContext
    {
        public TransferDbContext(DbContextOptions<TransferDbContext> options) : base(options)
        {
                
        }

        public DbSet<TransferLog> TransferLogs {  get; set; }

		protected override void OnModelCreating(ModelBuilder modelBuilder)
		{
			modelBuilder.Entity<TransferLog>(entity =>
			{
				entity.HasKey(e => e.Id);

				entity.Property(e => e.ToAccount)
					  .IsRequired()
					  .HasMaxLength(50);
				entity.Property(e => e.FromAccount)
					  .IsRequired()
					  .HasMaxLength(50);

				entity.Property(e => e.TransferAmount)
					  .HasPrecision(18, 2);
			});

			base.OnModelCreating(modelBuilder);
		}
	}
}
