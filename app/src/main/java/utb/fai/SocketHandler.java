package utb.fai;

import java.io.*;
import java.net.*;
import java.util.concurrent.*;
import java.util.Set;

public class SocketHandler {

	Socket mySocket;
	String clientID;
	ActiveHandlers activeHandlers;

	public String name = null;
    public boolean isNamed = false;
    public Set<String> rooms = ConcurrentHashMap.newKeySet();

	ArrayBlockingQueue<String> messages = new ArrayBlockingQueue<String>(20);
	CountDownLatch startSignal = new CountDownLatch(2);

	OutputHandler outputHandler = new OutputHandler();
	InputHandler inputHandler = new InputHandler();
	volatile boolean inputFinished = false;


	public SocketHandler(Socket mySocket, ActiveHandlers activeHandlers) {
		this.mySocket = mySocket;
		clientID = mySocket.getInetAddress().toString() + ":" + mySocket.getPort();
		this.activeHandlers = activeHandlers;
	}

	class OutputHandler implements Runnable {
		public void run() {
			OutputStreamWriter writer;
			try {
				System.err.println("DBG>Output handler starting for " + clientID);
				startSignal.countDown();
				startSignal.await();
				System.err.println("DBG>Output handler running for " + clientID);
				writer = new OutputStreamWriter(mySocket.getOutputStream(), "UTF-8");
				writer.write("\nYou are connected from " + clientID + "\n");
				writer.flush();
				while (!inputFinished) {
					String m = messages.take();
					writer.write(m + "\r\n"); 
					writer.flush();
					System.err.println("DBG>Message sent to " + clientID + ":" + m + "\n");
				}
			} catch (IOException e) {
				// TODO Auto-generated catch block
				e.printStackTrace();
			} catch (InterruptedException e) {
				// TODO Auto-generated catch block
				e.printStackTrace();
			}
			System.err.println("DBG>Output handler for " + clientID + " has finished.");

		}
	}

	class InputHandler implements Runnable {
        public void run() {
            try {
                System.err.println("DBG>Input handler starting for " + clientID);
                startSignal.countDown();
                startSignal.await();
                System.err.println("DBG>Input handler running for " + clientID);
                
                activeHandlers.add(SocketHandler.this);
                BufferedReader reader = new BufferedReader(new InputStreamReader(mySocket.getInputStream(), "UTF-8"));
                String request = "";

                
                while ((request = reader.readLine()) != null) {
                    request = request.trim();
                    if (request.isEmpty()) continue;

                    String candidateName = request;
                    if (request.startsWith("#setMyName ")) {
                        candidateName = request.substring(11).trim();
                    }

                    if (activeHandlers.registerName(SocketHandler.this, candidateName)) {
                        isNamed = true;
                        activeHandlers.joinRoom(SocketHandler.this, "public");
                        break;
                    }
                }

                if (!isNamed) {
                    inputFinished = true;
                    return;
                }

                
                while ((request = reader.readLine()) != null) {
                    request = request.trim();
                    if (request.isEmpty()) continue;

                    if (request.startsWith("#setMyName ")) {
                        String newName = request.substring(11).trim();
                        activeHandlers.registerName(SocketHandler.this, newName);
                    
                    } else if (request.startsWith("#join ")) {
                        String roomName = request.substring(6).trim();
                        if (!roomName.isEmpty() && !roomName.contains(" ")) {
                            activeHandlers.joinRoom(SocketHandler.this, roomName);
                        }
                    } else if (request.startsWith("#leave ")) {
                        String roomName = request.substring(7).trim();
                        activeHandlers.leaveRoom(SocketHandler.this, roomName);
                    } else if (request.equals("#groups")) {
                        String groups = activeHandlers.getGroups(SocketHandler.this);
                        OutputStreamWriter w = new OutputStreamWriter(mySocket.getOutputStream(), "UTF-8");
                    
                        w.write(groups + "\r\n");
                        w.flush();
                    } else if (request.startsWith("#sendPrivate ")) {
                        String[] parts = request.substring(13).split(" ", 2);
                        if (parts.length == 2) {
                            String targetName = parts[0];
                            String msg = parts[1];
                            activeHandlers.sendPrivateMessage(SocketHandler.this, targetName, msg);
                        }
                    } else {
                        activeHandlers.sendMessageToSharedRooms(SocketHandler.this, request);
                    }
                }

                inputFinished = true;
                messages.offer("OutputHandler, wakeup and die!");
            } catch (IOException e) {
                e.printStackTrace();
            } catch (InterruptedException e) {
                e.printStackTrace();
            } finally {
                synchronized (activeHandlers) {
                    activeHandlers.remove(SocketHandler.this);
                }
            }
            System.err.println("DBG>Input handler for " + clientID + " has finished.");
        }
    }
}
