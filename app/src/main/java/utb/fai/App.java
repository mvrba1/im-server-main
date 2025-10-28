package utb.fai;

import java.io.*;
import java.net.*;
import java.util.concurrent.*;

public class App {

    public static void main(String[] args) {
        int port = 33000;
        int maxConnections = 2;

        if (args.length > 0) {
            if (args[0].startsWith("--help")) {
                System.out.printf("""
                        Usage: Server [PORT] [MAX_CONNECTIONS]
                        If PORT is not specified, default port %d is used.
                        If MAX_CONNECTIONS is not specified, default number = %d.
                        """, port, maxConnections);
                return;
            }

            try {
                port = Integer.parseInt(args[0]);
            } catch (NumberFormatException e) {
                System.err.printf("Argument '%s' is not a valid port number, using default (%d)%n", args[0], port);
            }

            if (args.length > 1) {
                try {
                    maxConnections = Integer.parseInt(args[1]);
                } catch (NumberFormatException e) {
                    System.err.printf("Argument '%s' is not a valid number, using default (%d)%n", args[1], maxConnections);
                }
            }
        }

        System.out.printf("IM server listening on port %d (max connections = %d)...%n", port, maxConnections);

        ExecutorService pool = Executors.newFixedThreadPool(2 * maxConnections);
        ActiveHandlers activeHandlers = new ActiveHandlers();

        // --- Hlavní server smyčka ---
        try (ServerSocket serverSocket = new ServerSocket(port)) {
            while (true) {
                Socket clientSocket = serverSocket.accept();
                clientSocket.setKeepAlive(true);
                System.out.printf("Client connected: %s:%d%n",
                        clientSocket.getInetAddress().getHostAddress(),
                        clientSocket.getPort());

                SocketHandler handler = new SocketHandler(clientSocket, activeHandlers);
                handler.start(); // metoda uvnitř SocketHandler spustí obě vlákna
            }

        } catch (IOException e) {
            System.err.println("Server error: " + e.getMessage());
        } finally {
            shutdownAndAwaitTermination(pool);
        }
    }

    private static void shutdownAndAwaitTermination(ExecutorService pool) {
        pool.shutdown();
        try {
            if (!pool.awaitTermination(5, TimeUnit.SECONDS)) {
                pool.shutdownNow();
                if (!pool.awaitTermination(5, TimeUnit.SECONDS)) {
                    System.err.println("Thread pool did not terminate properly.");
                }
            }
        } catch (InterruptedException e) {
            pool.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
