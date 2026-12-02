import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import org.redisson.Redisson;
import org.redisson.api.RClientSideCaching;
import org.redisson.api.RedissonClient;
import org.redisson.api.options.ClientSideCachingOptions;
import org.redisson.client.codec.StringCodec;
import org.redisson.config.Config;
import org.redisson.config.Protocol;
import org.redisson.config.ReadMode;

public final class CacheClient {
    public static void main(String[] args) throws Exception {
        Config config = new Config();
        config.setProtocol(Protocol.RESP3);
        config.setCodec(StringCodec.INSTANCE);
        config.setThreads(2);
        config.setNettyThreads(2);
        if (args[0].equals("standalone")) {
            config.useSingleServer().setAddress(args[1]);
        } else {
            config.useClusterServers()
                    .addNodeAddress(Arrays.copyOfRange(args, 1, args.length))
                    .setReadMode(ReadMode.valueOf(args[0]));
        }
        RedissonClient client = Redisson.create(config);
        RClientSideCaching cache = null;
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(System.in))) {
            cache = client.getClientSideCaching(ClientSideCachingOptions.defaults());
            System.out.println("PROBE ready");
            for (String line; (line = reader.readLine()) != null; ) {
                String[] fields = line.split(" ", 3);
                String key = fields[1];
                String expected = fields[2];
                if (fields[0].equals("prime")) {
                    String value = cache.<String>getBucket(key).get();
                    System.out.println("PROBE prime " + value);
                } else {
                    String uncached = client.<String>getBucket(key).get();
                    String cached;
                    long until = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(1200);
                    do {
                        cached = cache.<String>getBucket(key).get();
                        if (expected.equals(cached)) {
                            break;
                        }
                        Thread.sleep(20);
                    } while (System.nanoTime() < until);
                    System.out.println("PROBE read " + uncached + " " + cached);
                }
            }
        } finally {
            if (cache != null) {
                cache.destroy();
            }
            client.shutdown();
        }
    }
}
