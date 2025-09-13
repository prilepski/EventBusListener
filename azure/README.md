# EventBusListener-Azure

## Description
EventBusListener-Azure is a C# console application that subscribes to Azure Event Hubs, processes incoming messages, and manages checkpoints using Azure Blob Storage. The application is designed for reliable, concurrent message processing and graceful shutdown, making it suitable for cloud-based event-driven architectures.

### Main Features
- Connects to Azure Event Hubs and listens for messages.
- Buffers messages in a thread-safe queue for processing.
- Processes messages concurrently using separate listener and processor threads.
- Stores checkpoints in Azure Blob Storage for reliable recovery.
- Handles errors and supports graceful shutdown via cancellation tokens.

## How to Build and Run

### Prerequisites
- .NET 9.0 SDK (or compatible version)
- Azure account with Event Hub and Blob Storage resources
- Update connection strings in `Program.cs` with your Azure credentials

### Build
```sh
cd azure
 dotnet build
```

### Run
```sh
cd azure
 dotnet run
```

## Implementation Design

The application is structured around a main `Program` class, which coordinates message listening and processing. It uses Azure SDKs for Event Hubs and Blob Storage, and leverages .NET concurrency primitives for robust operation.

- **Listener Thread**: Subscribes to Event Hubs, receives messages, and adds them to a blocking queue.
- **Processor Thread**: Consumes messages from the queue and processes them.
- **Checkpointing**: Updates checkpoints in Blob Storage after processing each message.
- **Error Handling**: Logs errors and exceptions during message processing.

### Class Diagram
The class diagram below illustrates the main classes and their relationships. For details, see the PlantUML source in `azure/dsl/solution-class-diagram.puml`.

![Class Diagram](dsl/solution-class-diagram.png)

---
For more details, see the source code and PlantUML diagram in the `dsl` folder.
