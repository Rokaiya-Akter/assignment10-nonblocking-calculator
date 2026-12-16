package sdchannels;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;

/**
 * Calculator protocol used by CalcServerSelector.
 *
 * Message format (plain text):
 *   client -> server : one line ending with '\n'
 *                      first  "X Y"   (two int operands)
 *                      then   the choice: 1, 2, 3, 4 or +, -, *, /
 *   server -> client : text that ends with an empty line ("\n\n"),
 *                      so the client knows where the message ends.
 */
public class CalcSelectorProtocol implements TCPProtocol {

  public static final String MENU =
      "Choose an operation\n"
    + "1. Addition (+)\n"
    + "2. Subtraction (-)\n"
    + "3. Multiplication (*)\n"
    + "4. Division (/)\n";
  public static final String WRONG_CHOICE = "Wrong choice! Choose again\n";
  public static final String END = "\n"; // empty line = end of a server message

  private final int bufSize; // Size of I/O buffer

  public CalcSelectorProtocol(int bufSize) {
    this.bufSize = bufSize;
  }

  /** Everything the server remembers about one client (attached to its key). */
  private static class ClientState {
    final ByteBuffer readBuf;   // bytes received from the client so far
    ByteBuffer writeBuf;        // reply that still has to be sent
    boolean waitingForChoice;   // false: expecting "X Y", true: expecting the choice
    int x, y;                   // the two operands

    ClientState(int bufSize) {
      readBuf = ByteBuffer.allocate(bufSize);
    }
  }

  public void handleAccept(SelectionKey key) throws IOException {
    SocketChannel clntChan = ((ServerSocketChannel) key.channel()).accept();
    if (clntChan == null) {
      return; // nonblocking accept: no connection was pending after all
    }
    clntChan.configureBlocking(false); // Must be nonblocking to register
    // Register the selector with the new channel for read and attach the client state
    clntChan.register(key.selector(), SelectionKey.OP_READ, new ClientState(bufSize));
    System.out.println("\nClient " + clntChan.socket().getRemoteSocketAddress()
        + " connected on port " + clntChan.socket().getLocalPort());
  }

  public void handleRead(SelectionKey key) throws IOException {
    // Client socket channel has pending data
    SocketChannel clntChan = (SocketChannel) key.channel();
    ClientState state = (ClientState) key.attachment();

    long bytesRead = clntChan.read(state.readBuf);
    if (bytesRead == -1) { // Did the other end close?
      System.out.println("\nClient " + clntChan.socket().getRemoteSocketAddress() + " disconnected");
      clntChan.close();
      return;
    }
    processLine(key, state);
  }

  public void handleWrite(SelectionKey key) throws IOException {
    // Channel is available for writing, and key is valid (i.e., client channel not closed)
    SocketChannel clntChan = (SocketChannel) key.channel();
    ClientState state = (ClientState) key.attachment();

    clntChan.write(state.writeBuf);
    if (!state.writeBuf.hasRemaining()) { // Reply completely written?
      state.writeBuf = null;
      // Nothing left to send, so we are interested in reads again
      key.interestOps(SelectionKey.OP_READ);
      // The client may already have sent its next line
      processLine(key, state);
    }
  }

  /**
   * If a complete line has arrived, builds the reply for it and
   * tells the selector that we now want to write.
   */
  private void processLine(SelectionKey key, ClientState state) throws IOException {
    String line = nextLine(state.readBuf);
    if (line == null) {
      if (!state.readBuf.hasRemaining()) { // buffer full and still no end of line
        key.channel().close();
      }
      return; // wait for more data
    }

    String reply = state.waitingForChoice ? handleChoice(state, line)
                                          : handleOperands(state, line);
    state.writeBuf = ByteBuffer.wrap((reply + END).getBytes(StandardCharsets.UTF_8));
    key.interestOps(SelectionKey.OP_WRITE);
  }

  /** First request: two int operands X and Y. Reply: the menu. */
  private String handleOperands(ClientState state, String line) {
    String[] parts = line.trim().split("\\s+");
    try {
      if (parts.length != 2) {
        throw new NumberFormatException();
      }
      state.x = Integer.parseInt(parts[0]);
      state.y = Integer.parseInt(parts[1]);
    } catch (NumberFormatException e) {
      return "Wrong operands! Send two integers X and Y\n";
    }
    state.waitingForChoice = true;
    return MENU;
  }

  /** Second request: the choice. Reply: the result, or "Wrong choice! Choose again". */
  private String handleChoice(ClientState state, String line) {
    int result;
    switch (line.trim()) {
      case "1": case "+":
        result = state.x + state.y;
        break;
      case "2": case "-":
        result = state.x - state.y;
        break;
      case "3": case "*":
        result = state.x * state.y;
        break;
      case "4": case "/":
        if (state.y == 0) {
          return "Division by zero is not possible! Choose again\n";
        }
        result = state.x / state.y; // int division
        break;
      default:
        return WRONG_CHOICE; // stay in the same state and wait for a new choice
    }
    state.waitingForChoice = false; // done: the client may send new operands
    return "RESULT: " + result + "\n";
  }

  /**
   * Takes one complete line (without '\n') out of the buffer,
   * or returns null if a whole line has not arrived yet.
   */
  private static String nextLine(ByteBuffer buf) {
    buf.flip(); // switch the buffer to reading mode
    String line = null;
    for (int i = 0; i < buf.limit(); i++) {
      if (buf.get(i) == '\n') {
        byte[] bytes = new byte[i + 1];
        buf.get(bytes); // consume the line together with '\n'
        line = new String(bytes, 0, i, StandardCharsets.UTF_8);
        break;
      }
    }
    buf.compact(); // keep what is left and switch back to filling mode
    return line;
  }
}
