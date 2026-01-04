using MicroRabbit.Banking.Application.Interfaces;
using MicroRabbit.Banking.Application.Models;
using MicroRabbit.Banking.Domain.Models;
using Microsoft.AspNetCore.Mvc;

namespace MicroRabbit.Banking.Api.Controllers
{
    [Route("api/[controller]")]
    [ApiController]
    public class BankingController : ControllerBase
    {
        private readonly IAccountService _accountService;

        public BankingController(IAccountService accountService)
        {
            _accountService = accountService;
        }


        [HttpGet]
        public async Task<IEnumerable<Account>> GetAcounts()
        {
            return  await _accountService.GetAccounts();
        }

        [HttpPost]

        public  async Task<IActionResult>Post([FromBody] AccountTransfer accountTransfer)
        {
            await _accountService.Transfer(accountTransfer);

			return Ok(accountTransfer);
        }
    }
}
