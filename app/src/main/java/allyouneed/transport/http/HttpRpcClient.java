package allyouneed.transport.http;

import allyouneed.transport.RpcClient;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

public class HttpRpcClient implements RpcClient {
    private final HttpClient client = HttpClient.newHttpClient();
    private final String baseUrl;

    public HttpRpcClient(String host, int port) {
        this.baseUrl = "http://" + host + ":" + port;
    }

    @Override
    public String post(String path, String body) {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + path))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        try {
            HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
            return response.body();
        } catch (IOException | InterruptedException e) {
            throw new RuntimeException(e);
        }
    }
}
