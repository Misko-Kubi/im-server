package utb.fai;

import java.util.*;
import java.util.concurrent.*;

public class ActiveHandlers {
private static final long serialVersionUID = 1L;
    private final Set<SocketHandler> activeHandlersSet = ConcurrentHashMap.newKeySet();
    private final ConcurrentHashMap<String, Set<SocketHandler>> rooms = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, SocketHandler> usersByName = new ConcurrentHashMap<>();

    public synchronized boolean add(SocketHandler handler) {
        return activeHandlersSet.add(handler);
    }

    public synchronized boolean remove(SocketHandler handler) {
        activeHandlersSet.remove(handler);
        if (handler.name != null) {
            usersByName.remove(handler.name);
        }
        for (Set<SocketHandler> roomHandlers : rooms.values()) {
            roomHandlers.remove(handler);
        }
        return true;
    }

    public synchronized boolean registerName(SocketHandler handler, String newName) {
        if (newName == null || newName.contains(" ") || newName.isEmpty()) {
            return false;
        }
        
        if (usersByName.containsKey(newName) && usersByName.get(newName) != handler) {
            return false;
        }
        if (handler.name != null) {
            usersByName.remove(handler.name);
        }
        handler.name = newName;
        usersByName.put(newName, handler);
        return true;
    }

    public synchronized void joinRoom(SocketHandler handler, String roomName) {
        rooms.computeIfAbsent(roomName, k -> ConcurrentHashMap.newKeySet()).add(handler);
        handler.rooms.add(roomName);
    }

    public synchronized void leaveRoom(SocketHandler handler, String roomName) {
        Set<SocketHandler> roomHandlers = rooms.get(roomName);
        if (roomHandlers != null) {
            roomHandlers.remove(handler);
        }
        handler.rooms.remove(roomName);
    }

    public synchronized void sendMessageToSharedRooms(SocketHandler sender, String message) {
        Set<SocketHandler> recipients = ConcurrentHashMap.newKeySet();
        for (String room : sender.rooms) {
            Set<SocketHandler> roomHandlers = rooms.get(room);
            if (roomHandlers != null) {
                recipients.addAll(roomHandlers);
            }
        }
        recipients.remove(sender);

        String formattedMessage = "[" + sender.name + "] >> " + message;
        for (SocketHandler recipient : recipients) {
            if (!recipient.messages.offer(formattedMessage)) {
                System.err.printf("Client %s message queue is full, dropping the message!\n", recipient.clientID);
            }
        }
    }

    public synchronized boolean sendPrivateMessage(SocketHandler sender, String targetName, String message) {
        SocketHandler target = usersByName.get(targetName);
        if (target == null) {
            return false;
        }

        String formattedMessage = "[" + sender.name + "] >> " + message;
        if (!target.messages.offer(formattedMessage)) {
            System.err.printf("Client %s message queue is full, dropping the message!\n", target.clientID);
        }
        return true;
    }

    public synchronized String getGroups(SocketHandler handler) {
        List<String> sortedRooms = new ArrayList<>(handler.rooms);
        Collections.sort(sortedRooms);
        return String.join(",", sortedRooms);
    }
}
