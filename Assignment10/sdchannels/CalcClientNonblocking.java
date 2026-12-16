package sdchannels;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.SocketException;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;

/**
 * Assignment 10, Task 2: nonblocking TCP client for CalcServerSelector.
 *
 * Run:  java sdchannels.CalcClientNonblocking <Server> <Port> <X> <Y>
 * e.g.  java sdchannels.CalcClientNonblocking localhost 5001 12 4
 */
public class CalcClientNonblocking {

  private static final int BUFSIZE = 256;

  public static void main(String[] args) throws Exception {
    if (args.length != 4) { // Test for correct # of args
      throw new IllegalArgumentException("Parameter(s): <Server> <Port> <X> <Y>");
    }
    String server = args[0];                 // Server name or IP address
    int servPort = Integer.parseInt(args[1]);
    int x = Integer.parseInt(args[2]);       // first operand
    int y = Integer.parseInt(args[3]);       // second operand

    // Create channel and set to nonblocking
    SocketChannel clntChan = SocketChannel.open();
    clntChan.configureBlocking(false);

    // Initiate connection to server and repeatedly poll until complete
    if (!clntChan.connect(new InetSocketAddress(server, servPort))) {
      while (!clntChan.finishConnect()) {
        System.out.print("."); // Do something else
        Thread.sleep(10);
      }
    }
    System.out.println("Connected to " + server + ":" + servPort);

    ByteBuffer readBuf = ByteBuffer.allocate(BUFSIZE);
    BufferedReader keyboard = new BufferedReader(new InputStreamReader(System.in));

    // 1. Send the two operands, 2. receive and show the menu
    send(clntChan, x + " " + y);
    String reply = receive(clntChan, readBuf);
    System.out.print(reply);

    if (reply.startsWith("Choose an operation")) {
      // 3. Send the choice until the server returns the result
      while (true) {
        System.out.print("Your choice: ");
        String choice = keyboard.readLine();
        if (choice == null) { // no more keyboard input
          break;
        }
        choice = choice.trim();
        if (choice.isEmpty()) {
          continue;
        }
        send(clntChan, choice);
        reply = receive(clntChan, readBuf);
        System.out.print(reply);
        if (reply.startsWith("RESULT")) {
          break;
        }
      }
    }
    clntChan.close();
  }

  /** Sends one line to the server. write() may send only a part, so we repeat. */
  private static void send(SocketChannel chan, String line)
      throws IOException, InterruptedException {
    ByteBuffer writeBuf = ByteBuffer.wrap((line + "\n").getBytes(StandardCharsets.UTF_8));
    while (writeBuf.hasRemaining()) {
      if (chan.write(writeBuf) == 0) {
        Thread.sleep(10); // Do something else
      }
    }
  }

  /**
   * Receives one server message. A message ends with an empty line ("\n\n").
   * read() never blocks: it returns 0 when nothing has arrived yet, so we poll.
   */
  private static String receive(SocketChannel chan, ByteBuffer readBuf)
      throws IOException, InterruptedException {
    StringBuilder message = new StringBuilder();
    while (true) {
      int end = message.indexOf("\n\n");
      if (end != -1) {
        return message.substring(0, end + 1); // without the empty line
      }
      readBuf.clear();
      int bytesRcvd = chan.read(readBuf);
      if (bytesRcvd == -1) {
        throw new SocketException("Connection closed prematurely");
      }
      if (bytesRcvd == 0) {
        Thread.sleep(10); // Nothing yet: do something else
        continue;
      }
      readBuf.flip();
      message.append(StandardCharsets.UTF_8.decode(readBuf));
    }
  }
}
