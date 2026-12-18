
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Opc.Ua;
using Opc.Ua.Client;
using Opc.Ua.Client.Subscriptions;
using Opc.Ua.Client.Subscriptions.MonitoredItems;

const string endpointUrl =
    "opc.tcp://KIET-IT:53530/OPCUA/SimulationServer";

// 1. Create application builder
HostApplicationBuilder builder =
    Host.CreateApplicationBuilder(args);

builder.Logging.SetMinimumLevel(LogLevel.Warning);

// 2. Configure OPC UA client
builder.Services
    .AddOpcUa()
    .AddClient(options =>
    {
        options.ApplicationName = "OPCUA_Simple_Demo";
        options.ApplicationUri =
            "urn:KIET-IT:OPCUA_Simple_Demo";
        options.ProductUri =
            "urn:example.com:OPCUA_Simple_Demo";

        options.PkiRoot = Path.Combine(
            builder.Environment.ContentRootPath,
            "pki");
    })
    .AddDiscoveryAndConnect(options =>
    {
        options.DiscoveryUrl = endpointUrl;

        options.SecurityMode =
            MessageSecurityMode.SignAndEncrypt;

        options.SecurityPolicyUri =
            SecurityPolicies.Basic256Sha256;
    });

// 3. Start application host
using IHost host = builder.Build();

await host.StartAsync();

using var timeout =
    new CancellationTokenSource(TimeSpan.FromMinutes(1));

try
{
    // 4. Get OPC UA connection service
    var connect = host.Services.GetRequiredService<
        Func<CancellationToken, Task<ManagedSession>>>();

    // 5. Connect to OPC UA server
    await using ManagedSession session =
        await connect(timeout.Token);

    Console.WriteLine("Connected Successfully!");
    Console.WriteLine($"Endpoint: {endpointUrl}");
    Console.WriteLine($"Connected: {session.Connected}");

    // 6. Define NodeId
    var nodeId = new NodeId(1006, 3);

    // 7. Prepare read request
    var requests = new ArrayOf<ReadValueId>(
        new ReadValueId[]
        {
            new ReadValueId
            {
                NodeId = nodeId,
                AttributeId = Attributes.Value
            }
        });

    // 8. Read initial value
    ReadResponse response = await session.ReadAsync(
        null,
        0,
        TimestampsToReturn.Both,
        requests,
        timeout.Token);

    var value = response.Results[0];

    Console.WriteLine();
    Console.WriteLine("OPC UA Variable Details");
    Console.WriteLine("-----------------------");
    Console.WriteLine($"NodeId: {nodeId}");
    Console.WriteLine($"Status: {value.StatusCode}");

    if (StatusCode.IsBad(value.StatusCode))
    {
        Console.WriteLine("Read failed.");
        return;
    }

    Console.WriteLine(
        $"Value: {value.WrappedValue.AsBoxedObject()}");

    Console.WriteLine(
        $"Data Type: {value.WrappedValue.TypeInfo.BuiltInType}");

    // ==========================================
    // 9. CREATE OPC UA DATA CHANGE SUBSCRIPTION
    // ==========================================

    Console.WriteLine();
    Console.WriteLine("Starting OPC UA Subscription...");

    using var subscriptionCts =
        new CancellationTokenSource();

    var streaming = session.DefaultStreaming;

    // Wait for ENTER to stop subscription
    var stopTask = Task.Run(() =>
    {
        Console.WriteLine("Press ENTER to stop subscription.");
        Console.ReadLine();
        subscriptionCts.Cancel();
    });

    try
    {
        Console.WriteLine("Monitoring NodeId: " + nodeId);
        Console.WriteLine("--------------------------------");

        await foreach (var change in
            streaming.SubscribeDataChangesAsync(
                nodeId,
                options: new Opc.Ua.Client.Subscriptions.MonitoredItems.MonitoredItemOptions
                {
                    SamplingInterval = TimeSpan.FromMilliseconds(500),
                     QueueSize = 10
                },
                ct: subscriptionCts.Token))
        {
            Console.WriteLine();
            Console.WriteLine("DATA CHANGE NOTIFICATION");
            Console.WriteLine("------------------------");

            //Console.WriteLine($"NodeId: {nodeId}");
            Console.WriteLine($"Value: {change.Value}");
            Console.WriteLine($"Time: {DateTime.Now}");
        }
    }
    catch (OperationCanceledException)
    {
        Console.WriteLine("Subscription stopped.");
    }

    await stopTask;
}
catch (ServiceResultException ex)
{
    Console.WriteLine("OPC UA Connection Error:");
    Console.WriteLine(ex.Message);
}
catch (OperationCanceledException)
{
    Console.WriteLine("Operation cancelled or connection timed out.");
}
catch (Exception ex)
{
    Console.WriteLine($"Unexpected error: {ex.Message}");
}
finally
{
    await host.StopAsync();
}
