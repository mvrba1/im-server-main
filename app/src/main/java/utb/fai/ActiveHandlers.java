package utb.fai;

import java.util.*;

public class ActiveHandlers {

    private static final long serialVersionUID = 1L;
    private final Set<SocketHandler> activeClients = new HashSet<>();
    private final Map<String, SocketHandler> nameDirectory = new HashMap<>();
    private final Map<String, Set<SocketHandler>> roomMap = new HashMap<>();

    public synchronized void broadcast(SocketHandler sender, String message) {
        for (SocketHandler client : activeClients) {
            if (client == sender) continue;
            if (!client.messages.offer(message)) {
                System.err.printf("Queue overflow for client %s – dropping message!\n", client.clientID);
            }
        }
    }

    public synchronized boolean assignName(SocketHandler handler, String newName) {
        SocketHandler existing = nameDirectory.get(newName);
        if (existing != null && existing != handler) return false;
        if (handler.userName != null) {
            nameDirectory.remove(handler.userName, handler);
        }
        handler.userName = newName;
        nameDirectory.put(newName, handler);
        return true;
    }

    public synchronized void joinRoom(String room, SocketHandler handler) {
        roomMap.computeIfAbsent(room, r -> new HashSet<>()).add(handler);
    }

    public synchronized void leaveRoom(String room, SocketHandler handler) {
        Set<SocketHandler> members = roomMap.get(room);
        if (members == null) return;
        members.remove(handler);
        if (members.isEmpty()) {
            roomMap.remove(room);
        }
    }

    public synchronized Set<String> getUserRooms(SocketHandler handler) {
        Set<String> result = new LinkedHashSet<>();
        for (Map.Entry<String, Set<SocketHandler>> entry : roomMap.entrySet()) {
            if (entry.getValue().contains(handler)) {
                result.add(entry.getKey());
            }
        }
        return result;
    }

    public synchronized void broadcastWithinRooms(SocketHandler sender, String message) {
        Set<SocketHandler> recipients = new HashSet<>();
        roomMap.forEach((room, members) -> {
            if (members.contains(sender)) {
                recipients.addAll(members);
            }
        });
        recipients.remove(sender);
        for (SocketHandler client : recipients) {
            if (!client.messages.offer(message)) {
                System.err.printf("Queue overflow for client %s – dropping message!\n", client.clientID);
            }
        }
    }

    public synchronized boolean sendPrivateMessage(String recipientName, String message, SocketHandler sender) {
        SocketHandler recipient = nameDirectory.get(recipientName);
        if (recipient == null) return false;
        if (!recipient.messages.offer(message)) {
            System.err.printf("Queue overflow for client %s – dropping private message!\n", recipient.clientID);
        }
        return true;
    }

    public synchronized boolean register(SocketHandler handler) {
        boolean added = activeClients.add(handler);
        if (added) {
            joinRoom("public", handler);
        }
        return added;
    }

    public synchronized boolean unregister(SocketHandler handler) {
        if (handler.userName != null) {
            nameDirectory.remove(handler.userName, handler);
        }
        roomMap.values().forEach(set -> set.remove(handler));
        roomMap.entrySet().removeIf(entry -> entry.getValue().isEmpty());
        return activeClients.remove(handler);
    }
}
