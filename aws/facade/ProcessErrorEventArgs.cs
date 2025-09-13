namespace Azure.Messaging.ServiceBus
{
    public class ProcessErrorEventArgs
    {
        /// <summary>Gets the exception that triggered the call to the error event handler.</summary>
        public Exception? Exception { get; set;}    
    }
}