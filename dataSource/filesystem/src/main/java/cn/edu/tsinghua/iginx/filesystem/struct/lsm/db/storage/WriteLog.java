/*
 * IGinX - the polystore system with high performance
 * Copyright (C) Tsinghua University
 * TSIGinX@gmail.com
 *
 * This program is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License as published by the Free Software Foundation; either
 * version 3 of the License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
 * Lesser General Public License for more details.
 *
 * You should have received a copy of the GNU Lesser General Public License
 * along with this program; if not, write to the Free Software Foundation,
 * Inc., 51 Franklin Street, Fifth Floor, Boston, MA  02110-1301, USA.
 */
package cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.storage;

import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.buffer.MemTable;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.storage.manifest.ManifestStore;
import java.io.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.CRC32;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Inserts that are acknowledged but not yet part of a manifest.
 *
 * <p>A log is named after the manifest sequence it follows. A checkpoint creates the next log,
 * publishes the manifest and only then deletes the previous log. A manifest that has reached the
 * sequence of a log therefore covers every older log, even if deleting them failed.
 *
 * <p>Deletes are never logged. One that hits buffered rows is a checkpoint itself.
 *
 * <p>Files are written through {@link RandomAccessFile}. Interrupting a thread inside a {@code
 * FileChannel} would close the log for every other writer.
 */
public final class WriteLog {
  private static final Logger LOGGER = LoggerFactory.getLogger(WriteLog.class);
  private static final Pattern NAME = Pattern.compile("wal([0-9]{19})\\.log");
  private static final byte[] HEADER = "IGinX FileLsm WAL 1\n".getBytes(StandardCharsets.US_ASCII);
  // Marker, length and checksum, then the position known to be durable when it was appended.
  private static final int RECORD = 0x57414C52, OVERHEAD = 20, CHECKED = 12;

  private final Path path;
  private final RandomAccessFile file;
  private final ManifestStore.Faults faults;
  private final Object lock = new Object();
  // Records nobody has written yet. Whoever finds the file idle writes all of them.
  private ByteArrayOutputStream pending = new ByteArrayOutputStream();
  private long appended, written, synced;
  private boolean busy, retired;
  private IOException failure;

  private WriteLog(Path path, RandomAccessFile file, ManifestStore.Faults faults) {
    this.path = path;
    this.file = file;
    this.faults = faults;
  }

  /** The new log is durable before the manifest that starts it, whatever the sync mode. */
  public static WriteLog create(Path root, long sequence, ManifestStore.Faults faults)
      throws IOException {
    Path path = root.resolve(String.format("wal%019d.log", sequence));
    Files.deleteIfExists(path);
    RandomAccessFile file = new RandomAccessFile(path.toFile(), "rw");
    WriteLog log = new WriteLog(path, file, faults);
    try {
      file.write(HEADER);
      file.getFD().sync();
      ManifestStore.forceDirectory(root);
      log.appended = log.written = log.synced = file.getFilePointer();
      return log;
    } catch (IOException | RuntimeException e) {
      log.discard();
      throw e;
    }
  }

  public Path path() {
    return path;
  }

  public boolean empty() {
    synchronized (lock) {
      return appended == HEADER.length;
    }
  }

  /** The next write has to replace this log with a checkpoint. */
  public boolean broken() {
    synchronized (lock) {
      return failure != null;
    }
  }

  public void fail(IOException problem) {
    synchronized (lock) {
      if (failure == null) failure = problem;
    }
  }

  /**
   * Queues one record in memory. Callers serialize appends, and call {@link #commit} afterwards
   * without holding that lock.
   *
   * @return the position to commit
   */
  public long append(MemTable.Batch batch) throws IOException {
    long durable;
    synchronized (lock) {
      durable = synced;
    }
    ByteArrayOutputStream bytes = new ByteArrayOutputStream(256);
    DataOutputStream out = new DataOutputStream(bytes);
    out.writeInt(RECORD);
    out.writeLong(0);
    out.writeLong(durable);
    batch.write(out);
    byte[] record = bytes.toByteArray();
    ByteBuffer.wrap(record)
        .putInt(4, record.length - OVERHEAD)
        .putInt(8, checksum(record, CHECKED, record.length - CHECKED));
    synchronized (lock) {
      pending.write(record, 0, record.length);
      return appended += record.length;
    }
  }

  /**
   * Returns once everything up to the position is handed to the operating system, or on disk if
   * durable. Callers that arrive during a write share the next one.
   */
  public void commit(long position, boolean durable) throws IOException {
    boolean interrupted = false;
    byte[] records;
    long end;
    synchronized (lock) {
      while (busy && !retired && failure == null && (durable ? synced : written) < position) {
        try {
          lock.wait();
        } catch (InterruptedException e) {
          interrupted = true; // The row is already visible. Report whether it was logged.
        }
      }
      if (interrupted) Thread.currentThread().interrupt();
      if (retired || (durable ? synced : written) >= position) return;
      if (failure != null) throw new IOException("Cannot write " + path, failure);
      busy = true;
      records = pending.toByteArray();
      pending = new ByteArrayOutputStream();
      end = appended;
    }
    IOException problem = null;
    try {
      faults.check(ManifestStore.Stage.LOG);
      file.write(records);
      if (durable) {
        faults.check(ManifestStore.Stage.LOG_SYNC);
        file.getFD().sync();
      }
    } catch (IOException e) {
      problem = e;
    }
    synchronized (lock) {
      busy = false;
      if (problem == null) {
        written = end;
        if (durable) synced = end;
      } else if (failure == null) failure = problem;
      lock.notifyAll();
    }
    if (problem != null) throw new IOException("Cannot write " + path, problem);
  }

  public void sync() throws IOException {
    long position;
    synchronized (lock) {
      position = appended;
    }
    commit(position, true);
  }

  /** A published manifest covers every record, so waiting callers are done. */
  public void retire() {
    boolean interrupted = false;
    synchronized (lock) {
      retired = true;
      lock.notifyAll();
      while (busy) {
        try {
          lock.wait();
        } catch (InterruptedException e) {
          interrupted = true;
        }
      }
    }
    if (interrupted) Thread.currentThread().interrupt();
    try {
      file.close();
    } catch (IOException e) {
      LOGGER.warn("Cannot close {}", path, e);
    }
  }

  /** Removes a log whose manifest was not published. */
  public boolean discard() {
    retire();
    try {
      Files.deleteIfExists(path);
      return true;
    } catch (IOException e) {
      LOGGER.warn("Cannot remove unused {}", path, e);
      return false;
    }
  }

  /** What an earlier writer left behind. */
  public static final class Replay {
    /** Oldest first. A newer log marks the older ones as covered, so delete in this order. */
    public final List<Path> files = new ArrayList<>();

    public final Set<Path> damaged = new HashSet<>();
    public long records, last = -1;
  }

  private enum After {
    NOTHING,
    UNSYNCED,
    SYNCED
  }

  private static SortedMap<Long, Path> logs(Path root) throws IOException {
    SortedMap<Long, Path> logs = new TreeMap<>();
    try (DirectoryStream<Path> entries = Files.newDirectoryStream(root, "wal*.log")) {
      for (Path entry : entries) {
        Matcher name = NAME.matcher(entry.getFileName().toString());
        if (name.matches() && Files.isRegularFile(entry, LinkOption.NOFOLLOW_LINKS))
          logs.put(Long.parseLong(name.group(1)), entry);
      }
    } catch (DirectoryIteratorException e) {
      throw e.getCause();
    }
    return logs;
  }

  // Every log older than the newest one the manifest has reached is covered by the manifest.
  private static SortedMap<Long, Path> uncovered(SortedMap<Long, Path> logs, long sequence) {
    SortedMap<Long, Path> reached = logs.headMap(sequence + 1);
    return reached.isEmpty() ? logs : logs.tailMap(reached.lastKey());
  }

  /** For read-only views, which never replay. */
  public static boolean pending(Path root, long sequence) throws IOException {
    for (Path path : uncovered(logs(root), sequence).values()) {
      try {
        if (Files.size(path) > HEADER.length) return true;
      } catch (NoSuchFileException checkpointed) {
        // A live writer has just committed these rows.
      }
    }
    return false;
  }

  public static Replay replay(Path root, long sequence, Consumer<MemTable.Batch> apply)
      throws IOException {
    Replay result = new Replay();
    SortedMap<Long, Path> logs = logs(root);
    result.files.addAll(logs.values());
    if (!logs.isEmpty()) result.last = logs.lastKey();
    for (Path path : uncovered(logs, sequence).values()) {
      long size = Files.size(path), at = HEADER.length;
      if (size < at) continue; // Never finished, so no manifest and no record depends on it.
      try (DataInputStream in = open(path, 0)) {
        byte[] header = new byte[HEADER.length];
        in.readFully(header);
        if (!Arrays.equals(header, HEADER)) throw new IOException("Not a FileLsm log: " + path);
        for (byte[] record; (record = read(in, size - at)) != null; at += CHECKED + record.length) {
          DataInputStream body = new DataInputStream(new ByteArrayInputStream(record));
          body.readLong();
          apply.accept(MemTable.Batch.read(body));
          result.records++;
        }
      }
      if (at == size) continue;
      After after = after(path, at, size);
      if (after == After.NOTHING) {
        LOGGER.warn("Ignored an unfinished write of {} bytes at the end of {}", size - at, path);
        continue;
      }
      String problem = "Damaged FileLsm log " + path + " at byte " + at;
      if (after == After.SYNCED)
        throw new IOException(
            problem
                + ". Later acknowledged writes cannot be replayed. Restore the file, or move it"
                + " out of the unit to open without the writes from that byte on");
      // Never confirmed as durable. A power failure may keep later pages and lose earlier ones.
      LOGGER.error(
          "{}. Writes after it are not replayed. Keeping the file for inspection", problem);
      result.damaged.add(path);
      break;
    }
    return result;
  }

  private static DataInputStream open(Path path, long skip) throws IOException {
    InputStream in = Files.newInputStream(path);
    try {
      while (skip > 0) {
        long n = in.skip(skip);
        if (n <= 0) throw new EOFException(path.toString());
        skip -= n;
      }
      return new DataInputStream(new BufferedInputStream(in, 1 << 16));
    } catch (IOException e) {
      in.close();
      throw e;
    }
  }

  /** The checked part of the next record, or null unless it is complete and intact. */
  private static byte[] read(DataInputStream in, long available) throws IOException {
    if (available < OVERHEAD || in.readInt() != RECORD) return null;
    int length = in.readInt(), checksum = in.readInt();
    if (length <= 0 || length > available - OVERHEAD) return null;
    byte[] record = new byte[OVERHEAD - CHECKED + length];
    in.readFully(record);
    return checksum(record, 0, record.length) == checksum ? record : null;
  }

  /** Whether intact records follow, and whether one of them knew the damaged bytes as durable. */
  private static After after(Path path, long bad, long size) throws IOException {
    After result = After.NOTHING;
    try (DataInputStream in = open(path, bad + 1)) {
      int window = 0;
      for (long next = bad + 1; next < size; ) {
        window = window << 8 | in.readUnsignedByte();
        next++;
        if (window != RECORD || next - 4 <= bad) continue;
        try (DataInputStream candidate = open(path, next - 4)) {
          byte[] record = read(candidate, size - next + 4);
          if (record == null) continue;
          if (ByteBuffer.wrap(record).getLong() > bad) return After.SYNCED;
          result = After.UNSYNCED;
        }
      }
      return result;
    }
  }

  private static int checksum(byte[] bytes, int offset, int length) {
    CRC32 crc = new CRC32();
    crc.update(bytes, offset, length);
    return (int) crc.getValue();
  }
}
