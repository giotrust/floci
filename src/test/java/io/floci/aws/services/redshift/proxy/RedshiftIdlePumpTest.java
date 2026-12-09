package io.floci.aws.services.redshift.proxy;

import io.floci.aws.testing.ParallelLocks;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.ResourceAccessMode;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

import static org.junit.jupiter.api.Assertions.assertTrue;

@ResourceLock(value = ParallelLocks.PORTS, mode = ResourceAccessMode.READ)
class RedshiftIdlePumpTest {

    /** An idle pump must not hold the backend lock across its blocking read (it cost every Simple Query 200 ms). */
    @Test
    @Timeout(10)
    void idlePumpYieldsTheBackendAtOnce() throws Exception {
        try (ServerSocket clients = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
             ServerSocket backends = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
             Socket clientPeer = new Socket(InetAddress.getLoopbackAddress(), clients.getLocalPort());
             Socket client = clients.accept();
             Socket backendPeer = new Socket(InetAddress.getLoopbackAddress(), backends.getLocalPort());
             Socket backend = backends.accept()) {
            RedshiftInterceptingBridge bridge = new RedshiftInterceptingBridge(client, backend,
                    new ReentrantLock(true), RedshiftInterceptingBridge.PUMP_PARK_WAIT_MS);
            Thread loop = Thread.ofVirtual().start(bridge::run);
            Thread.sleep(100);
            long start = System.nanoTime();
            for (int i = 0; i < 5; i++) {
                assertTrue(bridge.runWithBackendOwned(() -> true));
            }
            long elapsedMillis = (System.nanoTime() - start) / 1_000_000;
            assertTrue(elapsedMillis < 200, "5 exchanges on an idle backend took " + elapsedMillis + " ms");
            clientPeer.close();
            loop.join(2000);
        }
    }

    /** A response answered by a backend-owned exchange while the pump waited for the lock leaves nothing to read. */
    @Test
    @Timeout(10)
    void pumpDoesNotReadOnceTheOwnedExchangeAnswered() throws Exception {
        try (ServerSocket clients = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
             ServerSocket backends = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
             Socket clientPeer = new Socket(InetAddress.getLoopbackAddress(), clients.getLocalPort());
             Socket client = clients.accept();
             Socket backendPeer = new Socket(InetAddress.getLoopbackAddress(), backends.getLocalPort());
             Socket backend = backends.accept()) {
            ReentrantLock backendLock = new ReentrantLock(true);
            RedshiftInterceptingBridge bridge = new RedshiftInterceptingBridge(client, backend, backendLock,
                    RedshiftInterceptingBridge.PUMP_PARK_WAIT_MS);
            Thread loop = Thread.ofVirtual().start(bridge::run);
            var field = RedshiftInterceptingBridge.class.getDeclaredField("coordinator");
            field.setAccessible(true);
            BackendResponseCoordinator coordinator = (BackendResponseCoordinator) field.get(bridge);

            backendLock.lock();
            BackendResponseCoordinator.Ticket ticket = coordinator.register(BackendResponseCoordinator.Operation.EXECUTE, null);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            while (!backendLock.hasQueuedThreads()) {
                assertTrue(System.nanoTime() < deadline, "the pump never queued for the backend lock");
                Thread.sleep(1);
            }
            coordinator.completeOwnedExecute(ticket, false);
            backendLock.unlock();

            long start = System.nanoTime();
            assertTrue(backendLock.tryLock(1, TimeUnit.SECONDS));
            long waitedMillis = (System.nanoTime() - start) / 1_000_000;
            backendLock.unlock();
            assertTrue(waitedMillis < 100, "the pump held the backend lock for " + waitedMillis + " ms with nothing pending");
            clientPeer.close();
            loop.join(2000);
        }
    }
}
