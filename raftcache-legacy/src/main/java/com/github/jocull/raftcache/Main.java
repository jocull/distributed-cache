package com.github.jocull.raftcache;

import com.github.jocull.raftcache.lib.data.PartitionMap;
import com.github.jocull.raftcache.lib.event.EventBus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

public class Main {
    private static final Logger LOGGER = LoggerFactory.getLogger(Main.class);

    public static void main(String[] args) {
        LOGGER.info("App start");
        run();
        LOGGER.info("App exiting");
    }

    private static void run() {
        final EventBus eventBus = new EventBus();
        final PartitionMap partitionMap = new PartitionMap(eventBus, 1024);
        final List<Thread> threads = IntStream.range(0, 8)
                .mapToObj(i -> {
                    Thread t = new Thread(new LargeThrashingTest(partitionMap, 50, 1024 * 10 * (i + 1)));
                    t.setName("data-pusher-" + i);
                    t.start();
                    return t;
                })
                .collect(Collectors.toList());
        for (Thread t : threads) {
            try {
                t.join();
            } catch (InterruptedException ex) {
                LOGGER.info("Interrupted", ex);
                Thread.currentThread().interrupt();
                return;
            }
        }
    }
}
