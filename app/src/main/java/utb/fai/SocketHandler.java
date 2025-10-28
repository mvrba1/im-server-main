package utb.fai;

import java.io.*;
import java.net.*;
import java.util.*;
import java.util.concurrent.*;

public class SocketHandler {

    private final Socket socket;
    final String clientID;
    final ActiveHandlers activeHandlers;
    final ArrayBlockingQueue<String> messages = new ArrayBlockingQueue<>(20);
    private final CountDownLatch startSignal = new CountDownLatch(2);
    volatile boolean inputClosed = false;
    volatile String userName = null;
    private final Thread outputThread;
    private final Thread inputThread;

    public SocketHandler(Socket socket, ActiveHandlers activeHandlers) {
        this.socket = socket;
        this.activeHandlers = activeHandlers;
        this.clientID = socket.getInetAddress().toString() + ":" + socket.getPort();
        this.outputThread = new Thread(new OutputHandler(), "Output-" + clientID);
        this.inputThread = new Thread(new InputHandler(), "Input-" + clientID);
    }

    public void start() {
        outputThread.start();
        inputThread.start();
    }

    private class OutputHandler implements Runnable {
        @Override
        public void run() {
            try (OutputStreamWriter writer = new OutputStreamWriter(socket.getOutputStream(), "UTF-8")) {
                System.err.println("DBG> Output handler starting for " + clientID);
                startSignal.countDown();
                startSignal.await();

                writer.write("\nConnected from " + clientID + "\n");
                writer.write("Welcome to the IM server!\n");
                writer.write("Enter your name (no spaces) or use '#setMyName <name>'.\n");
                writer.write("You are in room 'public' by default. Type #help for commands.\n");
                writer.flush();

                while (!inputClosed) {
                    String msg = messages.take();
                    writer.write(msg + "\r\n");
                    writer.flush();
                    System.err.println("DBG> Message sent to " + clientID + ": " + msg);
                }

            } catch (InterruptedException ignored) {
            } catch (IOException | RuntimeException e) {
                System.err.println("ERR> Output handler for " + clientID + " failed: " + e.getMessage());
            } finally {
                System.err.println("DBG> Output handler for " + clientID + " finished.");
            }
        }
    }

    private class InputHandler implements Runnable {
        @Override
        public void run() {
            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(socket.getInputStream(), "UTF-8"))) {

                System.err.println("DBG> Input handler starting for " + clientID);
                startSignal.countDown();
                startSignal.await();
                System.err.println("DBG> Input handler running for " + clientID);

                activeHandlers.register(SocketHandler.this);

                boolean nameSet = userName != null && !userName.isEmpty();
                String line;

                while ((line = reader.readLine()) != null) {
                    line = line.trim();
                    if (line.isEmpty()) continue;

                    if (!nameSet) {
                        handleInitialName(line);
                        nameSet = userName != null;
                        continue;
                    }

                    if (line.startsWith("#")) {
                        handleCommand(line);
                        continue;
                    }

                    String formatted = String.format("[%s] >> %s", userName, line);
                    activeHandlers.broadcastWithinRooms(SocketHandler.this, formatted);
                }

            } catch (InterruptedException ignored) {
            } catch (IOException | RuntimeException e) {
                System.err.println("ERR> Input handler for " + clientID + " failed: " + e.getMessage());
            } finally {
                inputClosed = true;
                messages.offer("Connection closed.");
                synchronized (activeHandlers) {
                    activeHandlers.unregister(SocketHandler.this);
                }
                System.err.println("DBG> Input handler for " + clientID + " finished.");
            }
        }

        private void handleInitialName(String line) throws InterruptedException {
            String chosenName = null;

            if (line.startsWith("#setMyName")) {
                String[] parts = line.split("\\s+", 2);
                if (parts.length == 2) chosenName = parts[1].trim();
            } else {
                chosenName = line;
            }

            if (chosenName == null || chosenName.isEmpty() || chosenName.contains(" ")) {
                messages.offer("Invalid name. Use '#setMyName <name>' (no spaces).");
                return;
            }

            if (activeHandlers.assignName(SocketHandler.this, chosenName)) {
                messages.offer("Name set to '" + userName + "'. You can now chat!");
            } else {
                messages.offer("Name '" + chosenName + "' is already taken. Try another.");
            }
        }

        private void handleCommand(String line) throws InterruptedException {
            if (line.startsWith("#setMyName")) {
                String[] parts = line.split("\\s+", 2);
                if (parts.length < 2 || parts[1].trim().isEmpty() || parts[1].contains(" ")) {
                    messages.offer("Usage: #setMyName <name> (no spaces)");
                } else if (activeHandlers.assignName(SocketHandler.this, parts[1].trim())) {
                    messages.offer("Name changed to '" + userName + "'.");
                } else {
                    messages.offer("Name '" + parts[1].trim() + "' is already taken.");
                }

            } else if (line.startsWith("#sendPrivate")) {
                String[] parts = line.split("\\s+", 3);
                if (parts.length < 3) {
                    messages.offer("Usage: #sendPrivate <name> <message>");
                    return;
                }
                String target = parts[1].trim();
                String msg = parts[2];
                boolean ok = activeHandlers.sendPrivateMessage(target,
                        String.format("[private][%s] >> %s", userName, msg),
                        SocketHandler.this);
                if (!ok) messages.offer("User '" + target + "' not found.");

            } else if (line.startsWith("#join")) {
                String[] parts = line.split("\\s+", 2);
                if (parts.length < 2 || parts[1].trim().isEmpty()) {
                    messages.offer("Usage: #join <room>");
                    return;
                }
                String room = parts[1].trim();
                activeHandlers.joinRoom(room, SocketHandler.this);
                messages.offer("Joined room '" + room + "'.");

            } else if (line.startsWith("#leave")) {
                String[] parts = line.split("\\s+", 2);
                if (parts.length < 2 || parts[1].trim().isEmpty()) {
                    messages.offer("Usage: #leave <room>");
                    return;
                }
                String room = parts[1].trim();
                activeHandlers.leaveRoom(room, SocketHandler.this);
                messages.offer("Left room '" + room + "'.");

            } else if (line.equals("#groups")) {
                Set<String> rooms = activeHandlers.getUserRooms(SocketHandler.this);
                messages.offer(String.join(",", rooms));

            } else if (line.equals("#help")) {
                messages.offer("Commands: #setMyName <name>, #sendPrivate <name> <msg>, #join <room>, #leave <room>, #groups");

            } else {
                messages.offer("Unknown command. Type #help.");
            }
        }
    }
}
