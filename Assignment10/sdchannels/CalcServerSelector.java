package sdchannels;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.util.Iterator;

/**
 * Assignment 10, Task 1: nonblocking TCP calculator server with a Selector.
 * It listens on 4 different ports at the same time, in a single thread.
 *
 * Run:  java sdchannels.CalcServerSelector 5001 5002 5003 5004
 */
public class CalcServerSelector {

  private static final int BUFSIZE = 256;  // Buffer size (bytes)
  private static final int TIMEOUT = 3000; // Wait timeout (milliseconds)
  private static final int NUM_PORTS = 4;  // The task asks for 4 different ports

  public static void main(String[] args) throws IOException {
    if (args.length != NUM_PORTS) { // Test for correct # of args
      throw new IllegalArgumentException("Parameter(s): <Port1> <Port2> <Port3> <Port4>");
    }

    // Create a selector to multiplex listening sockets and connections
    Selector selector = Selector.open();

    // Create a listening socket channel for each port and register it with the selector
    for (String arg : args) {
      ServerSocketChannel listnChannel = ServerSocketChannel.open();
      listnChannel.socket().bind(new InetSocketAddress(Integer.parseInt(arg)));
      listnChannel.configureBlocking(false); // must be nonblocking to register
      // Register selector with channel. The returned key is ignored
      listnChannel.register(selector, SelectionKey.OP_ACCEPT);
      System.out.println("Listening on port " + arg);
    }

    // Create a handler that implements the calculator protocol
    TCPProtocol protocol = new CalcSelectorProtocol(BUFSIZE);

    while (true) { // Run forever, processing available I/O operations
      // Wait for some channel to be ready (or timeout)
      if (selector.select(TIMEOUT) == 0) { // returns # of ready channels
        System.out.print(".");
        continue;
      }

      // Get iterator on set of keys with I/O to process
      Iterator<SelectionKey> keyIter = selector.selectedKeys().iterator();
      while (keyIter.hasNext()) {
        SelectionKey key = keyIter.next(); // Key is bit mask
        try {
          // Server socket channel has pending connection requests?
          if (key.isValid() && key.isAcceptable()) {
            protocol.handleAccept(key);
          }
          // Client socket channel has pending data?
          if (key.isValid() && key.isReadable()) {
            protocol.handleRead(key);
          }
          // Client socket channel is available for writing and
          // key is valid (i.e., channel not closed)?
          if (key.isValid() && key.isWritable()) {
            protocol.handleWrite(key);
          }
        } catch (IOException e) {
          // A problem with one client must not stop the whole server
          System.out.println("\nClient error: " + e.getMessage());
          key.cancel();
          key.channel().close();
        }
        keyIter.remove(); // remove from set of selected keys
      }
    }
  }
}
