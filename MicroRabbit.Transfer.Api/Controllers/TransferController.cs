using System.Collections.Generic;
using MicroRabbit.Tranfer.Application.Interfaces;
using MicroRabbit.Transfer.Domain.Models;
using Microsoft.AspNetCore.Mvc;

namespace MicroRabbit.Transfer.Api.Controllers
{

    [Route("api/[Controller]")]
    [ApiController]
    public class TransferController : ControllerBase
    {
        private readonly ITransferService _transferService;

        public TransferController(ITransferService transferService)
        {
            _transferService = transferService;
        }

        [HttpGet]

        public async Task<IEnumerable<TransferLog>> GetTransferLogs()
        {
             var transfers = await _transferService.GetTransferLogs();

            return transfers;
        }
    }
}
