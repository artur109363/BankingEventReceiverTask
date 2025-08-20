using System.ComponentModel.DataAnnotations;

namespace BankingApi.EventReceiver
{
    public class ProcessedMessage
    {
        [Key]
        public Guid Id { get; set; }
        public DateTime ProcessedAt { get; set; }
    }
}