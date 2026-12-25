package com.ziran.modules;

import android.util.Base64;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Locale;
import java.util.concurrent.LinkedBlockingQueue;
import javax.net.ssl.SSLSocketFactory;
import org.json.JSONArray;
import org.json.JSONObject;

/** WebSocket host. Requests enter through the module's checked TypeScript API. */
public final class WebSocket {
    private static final String GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
    private static final String HEX = "0123456789abcdef";
    private static final int CAPACITY = 8;
    private static final int CONNECT_MILLISECONDS = 15000;
    private static final int LAN_CONNECT_MILLISECONDS = 10000;
    private static final int CLOSE_MILLISECONDS = 5000;
    private static final int MAX_MESSAGE_BYTES = 8 << 20;
    private static final SecureRandom RANDOM = new SecureRandom();

    private static final class Connection {
        final int id;
        Socket socket;
        OutputStream output;
        final LinkedBlockingQueue<byte[]> outgoing = new LinkedBlockingQueue<>();
        final ArrayList<JSONObject> messages = new ArrayList<>();
        boolean opened;
        boolean reported;
        boolean failed;
        boolean closeSent;
        int closed;

        Connection(int id) {
            this.id = id;
        }
    }

    private final HashMap<Integer, Connection> connections = new HashMap<>();
    private int next;
    private boolean disposed;

    public WebSocket(android.content.Context application) {
    }

    public synchronized String call(String request) {
        try {
            if (disposed)
                return error("unavailable");
            JSONObject q = new JSONObject(request);
            String op = q.getString("op");
            if (op.equals("connect"))
                return connect(q);
            int id = q.getInt("id");
            Connection c = connections.get(id);
            if (c == null)
                return error("unknown");
            if (op.equals("poll"))
                return poll(c);
            if (op.equals("send"))
                return send(c, q);
            if (op.equals("close"))
                return close(c, q.optInt("code", 1000));
            return error("request");
        } catch (Exception failure) {
            return error("request");
        }
    }

    public synchronized void close() {
        disposed = true;
        for (Connection c : connections.values())
            shut(c);
        connections.clear();
    }

    private String connect(JSONObject q) throws Exception {
        URI uri = new URI(q.getString("url"));
        String scheme =
            uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
        if (!scheme.equals("ws") && !scheme.equals("wss") || uri.getHost() == null)
            return error("request");
        if (connections.size() >= CAPACITY)
            return error("busy");
        int id = ++next;
        Connection c = new Connection(id);
        connections.put(id, c);
        JSONArray headers = q.optJSONArray("headers");
        boolean lanOnly = q.optBoolean("lanOnly", false);
        Thread reader =
            new Thread(()
                           -> run(c, uri, scheme.equals("wss"), lanOnly, headers),
                "ziran-websocket");
        reader.setDaemon(true);
        reader.start();
        return new JSONObject().put("state", "started").put("id", id).toString();
    }

    private String poll(Connection c) throws Exception {
        if (c.closed != 0) {
            connections.remove(c.id);
            return events(c, c.closed);
        }
        if (c.failed) {
            connections.remove(c.id);
            return error("network");
        }
        if (c.opened && !c.reported) {
            c.reported = true;
            return new JSONObject().put("state", "open").toString();
        }
        if (!c.messages.isEmpty())
            return events(c, 0);
        return new JSONObject().put("state", "pending").toString();
    }

    private String events(Connection c, int closed) throws Exception {
        JSONArray messages = new JSONArray();
        for (JSONObject message : c.messages)
            messages.put(message);
        c.messages.clear();
        return new JSONObject()
            .put("state", "events")
            .put("messages", messages)
            .put("closed", closed)
            .toString();
    }

    private String send(Connection c, JSONObject q) throws Exception {
        if (!c.opened || c.closeSent || c.closed != 0 || c.failed)
            return error("state");
        if (q.has("text"))
            c.outgoing.add(
                frame(1, q.getString("text").getBytes(StandardCharsets.UTF_8)));
        else if (q.has("bytes"))
            c.outgoing.add(frame(2, decodeHex(q.getString("bytes"))));
        else
            return error("request");
        return new JSONObject().put("state", "sent").toString();
    }

    private String close(Connection c, int code) throws Exception {
        if (!c.opened || c.closeSent || c.closed != 0 || c.failed)
            return error("state");
        c.closeSent = true;
        c.outgoing.add(frame(8, new byte[] {(byte) (code >>> 8), (byte) code}));
        Thread timer = new Thread(() -> {
            try {
                Thread.sleep(CLOSE_MILLISECONDS);
            } catch (InterruptedException ignored) {
                return;
            }
            synchronized (this) {
                if (c.closed == 0)
                    c.closed = code;
                shut(c);
            }
        }, "ziran-websocket-close");
        timer.setDaemon(true);
        timer.start();
        return new JSONObject().put("state", "closed").toString();
    }

    private void run(
        Connection c, URI uri, boolean secure, boolean lanOnly, JSONArray headers) {
        InputStream input;
        try {
            int port = uri.getPort() > 0 ? uri.getPort() : secure ? 443 : 80;
            Socket socket = secure ? SSLSocketFactory.getDefault().createSocket()
                : lanOnly          ? new Socket(java.net.Proxy.NO_PROXY)
                                   : new Socket();
            socket.connect(new InetSocketAddress(uri.getHost(), port),
                lanOnly ? LAN_CONNECT_MILLISECONDS : CONNECT_MILLISECONDS);
            socket.setTcpNoDelay(true);
            input = socket.getInputStream();
            OutputStream output = socket.getOutputStream();
            synchronized (this) {
                c.socket = socket;
                c.output = output;
            }
            handshake(uri, port, secure, headers, input, output);
            Thread writer = new Thread(() -> drain(c), "ziran-websocket-writer");
            writer.setDaemon(true);
            writer.start();
            synchronized (this) {
                c.opened = true;
            }
        } catch (Exception failure) {
            synchronized (this) {
                c.failed = true;
                shut(c);
            }
            return;
        }
        try {
            read(c, input);
        } catch (Exception failure) {
            synchronized (this) {
                if (c.closed == 0)
                    c.closed = 1006;
            }
        } finally {
            synchronized (this) {
                shut(c);
            }
        }
    }

    private static void handshake(URI uri, int port, boolean secure, JSONArray headers,
        InputStream input, OutputStream output) throws Exception {
        byte[] nonce = new byte[16];
        RANDOM.nextBytes(nonce);
        String key = Base64.encodeToString(nonce, Base64.NO_WRAP);
        String path = uri.getRawPath() == null || uri.getRawPath().isEmpty()
            ? "/"
            : uri.getRawPath();
        if (uri.getRawQuery() != null)
            path += "?" + uri.getRawQuery();
        boolean defaultPort = port == (secure ? 443 : 80);
        StringBuilder request = new StringBuilder();
        request.append("GET ").append(path).append(" HTTP/1.1\r\n");
        request.append("Host: ")
            .append(uri.getHost())
            .append(defaultPort ? "" : ":" + port)
            .append("\r\n");
        request.append("Upgrade: websocket\r\nConnection: Upgrade\r\n");
        request.append("Sec-WebSocket-Key: ").append(key).append("\r\n");
        request.append("Sec-WebSocket-Version: 13\r\n");
        if (headers != null) {
            for (int i = 0; i < headers.length(); i++) {
                JSONObject header = headers.getJSONObject(i);
                request.append(header.getString("name"))
                    .append(": ")
                    .append(header.getString("value"))
                    .append("\r\n");
            }
        }
        request.append("\r\n");
        output.write(request.toString().getBytes(StandardCharsets.ISO_8859_1));
        output.flush();

        String status = line(input);
        String[] parts = status.split(" ");
        if (parts.length < 2 || !parts[1].equals("101"))
            throw new IOException("handshake status " + status);
        String expected = Base64.encodeToString(
            MessageDigest.getInstance("SHA-1").digest(
                (key + GUID).getBytes(StandardCharsets.ISO_8859_1)),
            Base64.NO_WRAP);
        boolean accepted = false;
        for (String header = line(input); !header.isEmpty(); header = line(input)) {
            int colon = header.indexOf(':');
            if (colon > 0
                && header.substring(0, colon).trim().equalsIgnoreCase(
                    "sec-websocket-accept"))
                accepted = header.substring(colon + 1).trim().equals(expected);
        }
        if (!accepted)
            throw new IOException("handshake accept mismatch");
    }

    private static String line(InputStream input) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        for (;;) {
            int value = input.read();
            if (value < 0)
                throw new IOException("handshake ended");
            if (value == '\n')
                break;
            if (value != '\r')
                bytes.write(value);
            if (bytes.size() > 8192)
                throw new IOException("handshake line too long");
        }
        return new String(bytes.toByteArray(), StandardCharsets.ISO_8859_1);
    }

    private void read(Connection c, InputStream input) throws Exception {
        ByteArrayOutputStream fragments = new ByteArrayOutputStream();
        int fragmentOpcode = 0;
        for (;;) {
            int first = readByte(input);
            int second = readByte(input);
            boolean last = (first & 0x80) != 0;
            int opcode = first & 0x0f;
            long length = second & 0x7f;
            if (length == 126)
                length = (readByte(input) << 8) | readByte(input);
            else if (length == 127) {
                length = 0;
                for (int i = 0; i < 8; i++)
                    length = (length << 8) | readByte(input);
            }
            if (length < 0 || length > MAX_MESSAGE_BYTES)
                throw new IOException("frame too large");
            byte[] mask = null;
            if ((second & 0x80) != 0) {
                mask = new byte[4];
                readFully(input, mask);
            }
            byte[] payload = new byte[(int) length];
            readFully(input, payload);
            if (mask != null)
                for (int i = 0; i < payload.length; i++)
                    payload[i] ^= mask[i & 3];

            if (opcode == 8) {
                int code = payload.length >= 2
                    ? ((payload[0] & 255) << 8) | (payload[1] & 255)
                    : 1005;
                boolean reply;
                synchronized (this) {
                    reply = !c.closeSent;
                    c.closeSent = true;
                }
                if (reply)
                    write(c,
                        frame(8,
                            payload.length >= 2 ? new byte[] {payload[0], payload[1]}
                                                : new byte[0]));
                synchronized (this) {
                    c.closed = code;
                }
                return;
            }
            if (opcode == 9) {
                c.outgoing.add(frame(10, payload));
                continue;
            }
            if (opcode == 10)
                continue;
            if (opcode == 1 || opcode == 2) {
                fragmentOpcode = opcode;
                fragments.reset();
            } else if (opcode != 0 || fragmentOpcode == 0) {
                throw new IOException("unexpected opcode " + opcode);
            }
            fragments.write(payload);
            if (fragments.size() > MAX_MESSAGE_BYTES)
                throw new IOException("message too large");
            if (!last)
                continue;
            JSONObject message = new JSONObject().put("id", c.id);
            byte[] data = fragments.toByteArray();
            if (fragmentOpcode == 1)
                message.put("text",
                    StandardCharsets.UTF_8.newDecoder()
                        .onMalformedInput(CodingErrorAction.REPORT)
                        .onUnmappableCharacter(CodingErrorAction.REPORT)
                        .decode(ByteBuffer.wrap(data))
                        .toString());
            else
                message.put("bytes", encodeHex(data));
            fragmentOpcode = 0;
            synchronized (this) {
                c.messages.add(message);
            }
        }
    }

    private static int readByte(InputStream input) throws IOException {
        int value = input.read();
        if (value < 0)
            throw new IOException("connection ended");
        return value;
    }

    private static void readFully(InputStream input, byte[] target) throws IOException {
        for (int at = 0; at < target.length;) {
            int count = input.read(target, at, target.length - at);
            if (count < 0)
                throw new IOException("connection ended");
            at += count;
        }
    }

    /**
     * Writes queued frames off the caller's thread; Android forbids network
     * operations on the main thread.
     */
    private void drain(Connection c) {
        try {
            for (byte[] data = c.outgoing.take(); data.length > 0;
                data = c.outgoing.take())
                write(c, data);
        } catch (InterruptedException | IOException failure) {
            synchronized (this) {
                if (c.closed == 0)
                    c.closed = 1006;
                shut(c);
            }
        }
    }

    private static void write(Connection c, byte[] data) throws IOException {
        synchronized (c) {
            c.output.write(data);
            c.output.flush();
        }
    }

    private static byte[] frame(int opcode, byte[] payload) {
        ByteArrayOutputStream frame = new ByteArrayOutputStream(payload.length + 14);
        frame.write(0x80 | opcode);
        if (payload.length < 126) {
            frame.write(0x80 | payload.length);
        } else if (payload.length < 65536) {
            frame.write(0x80 | 126);
            frame.write(payload.length >>> 8);
            frame.write(payload.length);
        } else {
            frame.write(0x80 | 127);
            for (int shift = 56; shift >= 0; shift -= 8)
                frame.write((int) ((long) payload.length >>> shift));
        }
        byte[] mask = new byte[4];
        RANDOM.nextBytes(mask);
        frame.write(mask, 0, 4);
        for (int i = 0; i < payload.length; i++)
            frame.write(payload[i] ^ mask[i & 3]);
        return frame.toByteArray();
    }

    private static void shut(Connection c) {
        c.outgoing.add(new byte[0]);
        try {
            if (c.socket != null)
                c.socket.close();
        } catch (IOException ignored) {
        }
    }

    private static String error(String name) {
        try {
            return new JSONObject().put("state", "error").put("error", name).toString();
        } catch (Exception impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    private static String encodeHex(byte[] bytes) {
        char[] encoded = new char[bytes.length * 2];
        for (int i = 0, at = 0; i < bytes.length; i++) {
            encoded[at++] = HEX.charAt((bytes[i] >>> 4) & 15);
            encoded[at++] = HEX.charAt(bytes[i] & 15);
        }
        return new String(encoded);
    }

    private static byte[] decodeHex(String text) throws IOException {
        if (text.length() % 2 != 0)
            throw new IOException("odd hex length");
        byte[] bytes = new byte[text.length() / 2];
        for (int i = 0; i < bytes.length; i++) {
            int high = HEX.indexOf(text.charAt(i * 2));
            int low = HEX.indexOf(text.charAt(i * 2 + 1));
            if (high < 0 || low < 0)
                throw new IOException("invalid hex");
            bytes[i] = (byte) ((high << 4) | low);
        }
        return bytes;
    }
}
