package allyouneed.transport.http;

import allyouneed.transport.RpcClient;
import allyouneed.util.LoggerFactory;
import allyouneed.util.RetryPolicy;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

public class HttpRpcClient implements RpcClient {
    private final HttpClient client;
    private final String baseUrl;
    private final RetryPolicy retryPolicy;
    private final LoggerFactory.Logger logger = LoggerFactory.getLogger(HttpRpcClient.class);

    public HttpRpcClient(String host, int port) {
        this(host, port, new RetryPolicy());
    }

    public HttpRpcClient(String host, int port, RetryPolicy retryPolicy) {
        this.baseUrl = "http://" + host + ":" + port;
        this.retryPolicy = retryPolicy;
        this.client = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(1000))
                .build();
    }

    @Override
    public String post(String path, String body) {
        return retryPolicy.execute(() -> doPost(path, body));
    }

    private String doPost(String path, String body) throws IOException, InterruptedException {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + path))
                .timeout(Duration.ofMillis(1500))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
        logger.info("POST %s%s -> %d", baseUrl, path, response.statusCode());
        return response.body();
    }
}
