package allyouneed.transport;

public interface RpcClient {
    String post(String path, String body);
}
