using System.Net;
using System.Net.WebSockets;
using System.Text;

var server = new WebSocketChatServer();
await server.StartAsync("http://localhost:8086/");

public class WebSocketChatServer
{
    private readonly HttpListener _listener;
    private readonly Dictionary<WebSocket, string> _clients;
    private readonly object _lock = new object();

    public WebSocketChatServer()
    {
        _listener = new HttpListener();
        _clients = new Dictionary<WebSocket, string>();
    }

    public async Task StartAsync(string url)
    {
        _listener.Prefixes.Add(url);
        _listener.Start();
        Console.WriteLine($"WebSocket chat server started on {url}");

        while (true)
        {
            try
            {
                var context = await _listener.GetContextAsync();

                if (context.Request.IsWebSocketRequest)
                {
                    _ = HandleWebSocketAsync(context);
                }
                else
                {
                    context.Response.StatusCode = 400;
                    context.Response.Close();
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Error accepting connection: {ex.Message}");
            }
        }
    }

    private async Task HandleWebSocketAsync(HttpListenerContext context)
    {
        WebSocketContext webSocketContext = await context.AcceptWebSocketAsync(null);
        WebSocket webSocket = webSocketContext.WebSocket;

        try
        {
            // First, get the client's nickname
            string nickname = await ReceiveNicknameAsync(webSocket);

            lock (_lock)
            {
                _clients[webSocket] = nickname;
            }

            // Send system message that client joined
            var joinMessageObject = new { sender = "SYSTEM", content = $"{nickname} joined the chat", timestamp = DateTime.UtcNow };
            string joinMessage = System.Text.Json.JsonSerializer.Serialize(joinMessageObject);
            await BroadcastMessageAsync(joinMessage, null);

            Console.WriteLine($"{nickname} connected. Total clients: {_clients.Count}");

            // Handle incoming messages
            byte[] buffer = new byte[1024 * 4]; // 4KB buffer
            while (webSocket.State == WebSocketState.Open)
            {
                var result = await webSocket.ReceiveAsync(new ArraySegment<byte>(buffer), CancellationToken.None);

                if (result.MessageType == WebSocketMessageType.Text)
                {
                    string message = Encoding.UTF8.GetString(buffer, 0, result.Count);

                    // Broadcast the message to all clients with the sender's nickname
                    var messageObject = new { sender = nickname, content = message, timestamp = DateTime.UtcNow };
                    string jsonMessage = System.Text.Json.JsonSerializer.Serialize(messageObject);
                    await BroadcastMessageAsync(jsonMessage, webSocket);

                    Console.WriteLine($"Message from {nickname}: {message}");
                }
                else if (result.MessageType == WebSocketMessageType.Close)
                {
                    break;
                }
            }
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Error handling WebSocket: {ex.Message}");
        }
        finally
        {
            // Clean up client connection
            string disconnectedNickname = "Unknown";

            lock (_lock)
            {
                if (_clients.ContainsKey(webSocket))
                {
                    disconnectedNickname = _clients[webSocket];
                    _clients.Remove(webSocket);
                }
            }

            // Close the WebSocket if it's still open
            if (webSocket.State != WebSocketState.Closed && webSocket.State != WebSocketState.Aborted)
            {
                try
                {
                    await webSocket.CloseAsync(WebSocketCloseStatus.NormalClosure, "Connection closed", CancellationToken.None);
                }
                catch
                {
                    // Ignore errors during closing
                }
            }

            // Send system message that client left
            var leaveMessageObject = new { sender = "SYSTEM", content = $"{disconnectedNickname} left the chat", timestamp = DateTime.UtcNow };
            string leaveMessage = System.Text.Json.JsonSerializer.Serialize(leaveMessageObject);
            await BroadcastMessageAsync(leaveMessage, null);

            Console.WriteLine($"{disconnectedNickname} disconnected. Total clients: {_clients.Count}");
        }
    }

    private async Task<string> ReceiveNicknameAsync(WebSocket webSocket)
    {
        byte[] buffer = new byte[256];
        var result = await webSocket.ReceiveAsync(new ArraySegment<byte>(buffer), CancellationToken.None);

        if (result.MessageType == WebSocketMessageType.Text)
        {
            string nickname = Encoding.UTF8.GetString(buffer, 0, result.Count).Trim();

            // Validate nickname (non-empty and reasonable length)
            if (string.IsNullOrWhiteSpace(nickname) || nickname.Length > 30)
            {
                nickname = "Anonymous";
            }

            return nickname;
        }
        else
        {
            return "Anonymous";
        }
    }

    private async Task BroadcastMessageAsync(string message, WebSocket? excludeSocket = null)
    {
        WebSocket[] clientsToNotify;

        lock (_lock)
        {
            clientsToNotify = _clients
                .Where(kvp => kvp.Key != excludeSocket && kvp.Key.State == WebSocketState.Open)
                .Select(kvp => kvp.Key)
                .ToArray();
        }

        var messageBytes = Encoding.UTF8.GetBytes(message);

        var tasks = clientsToNotify.Select(async clientSocket =>
        {
            try
            {
                await clientSocket.SendAsync(
                    new ArraySegment<byte>(messageBytes, 0, messageBytes.Length),
                    WebSocketMessageType.Text,
                    true,
                    CancellationToken.None);
            }
            catch
            {
                // If sending fails, the client might have disconnected
                // We'll handle disconnections in the main loop
            }
        });

        await Task.WhenAll(tasks);
    }
}
