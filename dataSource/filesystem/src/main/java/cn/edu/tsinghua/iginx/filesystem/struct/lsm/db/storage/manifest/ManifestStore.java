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
package cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.storage.manifest;

import cn.edu.tsinghua.iginx.filesystem.struct.lsm.FileLsmConfig.Format;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.storage.manifest.Manifest.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.*;
import java.util.zip.CRC32;
import java.util.zip.CheckedOutputStream;
import org.slf4j.LoggerFactory;

/**
 * A single atomic rename of MANIFEST is the commit point. Unique immutable files make retries and
 * uncommitted files left by a crash harmless.
 */
public final class ManifestStore {
  public static final ObjectMapper JSON = new ObjectMapper();
  public static final String CURRENT = "MANIFEST";
  private static final String PREVIOUS = "MANIFEST.previous", LAYOUT = "LAYOUT";
  private static final String FILE = "table[0-9]{19}/[a-f0-9-]+\\.(parquet|arrow|tombstone)";
  private static final byte[] MAGIC = "IGinX FileLsm 1\n".getBytes(StandardCharsets.US_ASCII);
  private static final java.util.regex.Pattern SEGMENT_PATH = java.util.regex.Pattern.compile(FILE);
  private final Path root;
  private cn.edu.tsinghua.iginx.auth.FilePermissionManager.Checker readAccess;

  private void checkRead(Path file) throws IOException {
    if (readAccess != null) checkRealPath(file.toRealPath());
  }

  private void checkRealPath(Path file) throws IOException {
    if (readAccess != null && !readAccess.normalize(file.toString()).isPresent())
      throw new IOException("No filesystem READ permission for " + file);
  }

  private final Faults faults;
  private final Set<String> garbage = new HashSet<>();
  private int readers;
  private FileChannel writer;
  private final Set<String> staged = new HashSet<>();
  private boolean publishing;

  // Must also run before creating LOCK, so a rejected directory stays byte-for-byte unchanged.
  public static void checkWriterLayout(Path root) throws IOException {
    if (Files.isSymbolicLink(root)) throw new IOException("Linked storage unit " + root);
    if (Files.exists(root.resolve("tables"), LinkOption.NOFOLLOW_LINKS))
      throw new IOException("LegacyParquet unit " + root + " requires data.struct=LegacyParquet");
    if (!Files.exists(root.resolve(LAYOUT), LinkOption.NOFOLLOW_LINKS)) {
      try (DirectoryStream<Path> entries = Files.newDirectoryStream(root)) {
        for (Path entry : entries)
          if (!entry.getFileName().toString().equals("LOCK"))
            throw new IOException("Refusing to initialize a non-empty FileLsm unit " + root);
      }
    }
  }

  public void lockWriter() throws IOException {
    Files.createDirectories(root);
    checkWriterLayout(root);
    Path lock = root.resolve("LOCK");
    writer =
        FileChannel.open(
            lock, StandardOpenOption.CREATE, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
    try {
      if (writer.tryLock() == null) throw new IOException("FileLsm unit already open: " + root);
    } catch (IOException | RuntimeException e) {
      writer.close();
      throw new IOException("Cannot acquire FileLsm writer lock on " + root, e);
    }
  }

  public void closeWriter() throws IOException {
    if (writer != null) writer.close();
  }

  public synchronized void abort() {
    // An I/O failure after the commit rename is ambiguous. Leave those files for
    // recovery instead of deleting a potentially published generation.
    if (!publishing) garbage.addAll(staged);
    staged.clear();
    publishing = false;
    collect();
  }

  private Manifest previous;
  private byte[] mountedManifest;

  /** A read-only view is reusable only while the same complete generation is installed. */
  public boolean isCurrent() throws IOException {
    return mountedManifest != null
        && !Files.isSymbolicLink(root)
        && Arrays.equals(MAGIC, readMetadata(LAYOUT))
        && Arrays.equals(mountedManifest, readMetadata(CURRENT));
  }

  public enum Stage {
    WRITE,
    SYNC,
    RENAME,
    PUBLISH
  }

  public interface Faults {
    void check(Stage stage) throws IOException;
  }

  public interface Writer {
    void write(OutputStream stream) throws IOException;
  }

  public ManifestStore(Path path, Faults faults) {
    root = path.toAbsolutePath().normalize();
    this.faults = faults;
  }

  /** Independent staging list for output produced while foreground commits proceed. */
  public ManifestStore compactionStage() {
    return new ManifestStore(root, faults);
  }

  /**
   * Transfer ownership before publication so abort can distinguish a failed pre-commit from an
   * ambiguous rename. Caller serializes this with foreground publication.
   */
  public void publishCompaction(ManifestStore stage, Manifest old, Manifest next)
      throws IOException {
    staged.addAll(stage.staged);
    stage.staged.clear();
    publish(old, next);
  }

  public Path path(FileRef ref) throws IOException {
    return path(ref, root.toRealPath());
  }

  private Path path(FileRef ref, Path realRoot) throws IOException {
    if (ref == null || ref.name == null || !SEGMENT_PATH.matcher(ref.name).matches())
      throw new IOException("Invalid segment path in " + root);
    Path path = root.resolve(ref.name);
    BasicFileAttributes attributes =
        Files.readAttributes(path, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
    if (!attributes.isRegularFile()
        || attributes.size() != ref.size
        || Files.isSymbolicLink(path.getParent()))
      throw new IOException("Missing or incomplete FileLsm segment " + path);
    Path realPath = path.toRealPath();
    if (!realPath.startsWith(realRoot)) throw new IOException("Linked FileLsm segment " + path);
    checkRealPath(realPath);
    return path;
  }

  /** Only the locked writer owns immutable segment names. External readers recheck every hit. */
  @javax.annotation.Nullable
  public Path cachedPath(FileRef ref) throws IOException {
    return writer != null && writer.isOpen() ? null : path(ref);
  }

  private void checkReader() throws IOException {
    readAccess =
        cn.edu.tsinghua.iginx.auth.FilePermissionManager.getInstance()
            .getChecker(
                null,
                cn.edu.tsinghua.iginx.auth.utils.FilePermissionRuleNameFilters
                    .filesystemRulesWithDefault(),
                cn.edu.tsinghua.iginx.auth.entity.FileAccessType.READ);
    checkRead(root);
  }

  /** Discovery only. Never use this view to read records or to authorize opening data files. */
  public static final class Catalog {
    private final byte[] encoded;
    private final Set<String> paths;

    private Catalog(byte[] encoded, Manifest manifest) {
      this.encoded = encoded;
      Set<String> names = new TreeSet<>();
      for (Segment segment : manifest.segments)
        for (Column field : segment.columns) if (field.count > 0) names.add(field.name);
      paths = Collections.unmodifiableSet(names);
    }

    public Set<String> paths() {
      return paths;
    }

    public int weight() {
      return encoded.length + 256;
    }
  }

  private void validateIdentity(Manifest manifest) throws IOException {
    if (manifest.layout != 1
        || !root.getFileName().toString().equals(manifest.unit)
        || manifest.sequence < 0
        || manifest.format == null
        || !"UNCOMPRESSED".equals(manifest.encoding))
      throw new IOException("Unsupported layout, encoding or unit identity in " + root);
  }

  public Catalog catalog(Catalog cached) throws IOException {
    checkReader();
    if (Files.isSymbolicLink(root)
        || Files.exists(root.resolve("tables"))
        || !Arrays.equals(readMetadata(LAYOUT), MAGIC))
      throw new IOException("Invalid FileLsm unit " + root);
    byte[] encoded = readMetadata(CURRENT);
    if (cached != null && Arrays.equals(cached.encoded, encoded)) return cached;
    try {
      Manifest manifest = decode(encoded);
      validateIdentity(manifest);
      return new Catalog(encoded, manifest);
    } catch (RuntimeException ex) {
      throw new IOException("Invalid FileLsm catalog " + root, ex);
    }
  }

  public Manifest open(Format expected) throws IOException {
    if (expected == null) checkReader();
    if (Files.isSymbolicLink(root)) throw new IOException("Linked storage unit " + root);
    if (Files.exists(root.resolve("tables")))
      throw new IOException("LegacyParquet unit " + root + " requires LegacyParquet");
    if (expected != null && !Files.exists(root.resolve(LAYOUT))) {
      checkWriterLayout(root);
      writeAtomic(LAYOUT, MAGIC, false);
      Manifest empty = new Manifest(root.getFileName().toString(), expected, 0);
      writeAtomic(CURRENT, encode(empty), false);
      return empty;
    }
    if (!Arrays.equals(readMetadata(LAYOUT), MAGIC))
      throw new IOException("Unsupported FileLsm layout at " + root);
    try {
      byte[] encoded = readMetadata(CURRENT);
      Manifest manifest = decode(encoded);
      validateIdentity(manifest);
      if (expected != null && expected != manifest.format)
        throw new IOException(
            "Cannot change fileFormat from " + manifest.format + " to " + expected + " in " + root);
      // Reuse only within this open. Even equal-size replacements must pass the full CRC.
      Path realRoot = root.toRealPath();
      byte[] buffer = new byte[65536];
      for (Segment segment : manifest.segments) {
        if (segment.rows <= 0
            || segment.first > segment.last
            || segment.columns.isEmpty()
            || !segment.data.name.endsWith(manifest.format == Format.ARROW ? ".arrow" : ".parquet"))
          throw new IOException("Malformed FileLsm segment in " + root);
        verify(segment.data, realRoot, buffer);
        for (Column c : segment.columns) {
          if (c.count < 0 || c.count > segment.rows || c.tags == null)
            throw new IOException("Invalid column metadata in " + root);
          c.field();
        }
        for (FileRef ref : segment.tombstones) verify(ref, realRoot, buffer);
      }
      if (expected != null && Files.exists(root.resolve(PREVIOUS)))
        previous = decode(readMetadata(PREVIOUS));
      if (expected == null) mountedManifest = encoded;
      return manifest;
    } catch (IOException | RuntimeException e) {
      throw new IOException("Cannot open FileLsm unit " + root + ": " + e.getMessage(), e);
    }
  }

  private byte[] readMetadata(String name) throws IOException {
    Path file = root.resolve(name);
    BasicFileAttributes attributes =
        Files.readAttributes(file, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
    if (!attributes.isRegularFile() || attributes.size() > (64L << 20))
      throw new IOException("Missing or invalid " + file);
    checkRead(file);
    return Files.readAllBytes(file);
  }

  private static byte[] encode(Manifest manifest) throws IOException {
    byte[] data = JSON.writeValueAsBytes(manifest);
    CRC32 crc = new CRC32();
    crc.update(data);
    return ByteBuffer.allocate(data.length + 8).putLong(crc.getValue()).put(data).array();
  }

  private static Manifest decode(byte[] bytes) throws IOException {
    if (bytes.length < 8) throw new IOException("Truncated manifest");
    CRC32 crc = new CRC32();
    crc.update(bytes, 8, bytes.length - 8);
    if (ByteBuffer.wrap(bytes).getLong() != crc.getValue())
      throw new IOException("Invalid manifest checksum");
    return JSON.readValue(bytes, 8, bytes.length - 8, Manifest.class);
  }

  private static long checksum(Path file, byte[] buffer) throws IOException {
    CRC32 crc = new CRC32();
    try (InputStream in = Files.newInputStream(file)) {
      int n;
      while ((n = in.read(buffer)) != -1) {
        if (Thread.currentThread().isInterrupted())
          throw new InterruptedIOException("Interrupted while checking " + file);
        crc.update(buffer, 0, n);
      }
    }
    return crc.getValue();
  }

  public Path verify(FileRef ref) throws IOException {
    return verify(ref, root.toRealPath(), new byte[65536]);
  }

  private Path verify(FileRef ref, Path realRoot, byte[] buffer) throws IOException {
    Path file = path(ref, realRoot);
    if (checksum(file, buffer) != ref.checksum)
      throw new IOException("FileLsm checksum mismatch: " + file);
    return file;
  }

  public FileRef stage(long sequence, String suffix, Writer writer) throws IOException {
    // Share a table directory across a bounded run of commits. UUIDs remain unique across
    // retries, compaction and concurrent staging. Old per-sequence paths remain valid.
    long bucket = sequence - (sequence - 1) % 256;
    String table = String.format(Locale.ROOT, "table%019d", bucket);
    Path dir = root.resolve(table);
    if (!Files.isDirectory(dir, LinkOption.NOFOLLOW_LINKS)) {
      if (Files.isSymbolicLink(dir)) throw new IOException("Refusing linked table " + dir);
      Files.createDirectories(dir);
    }
    String name = table + "/" + UUID.randomUUID() + "." + suffix;
    Path temp = dir.resolve("segment-" + UUID.randomUUID() + ".tmp");
    boolean created = false;
    try {
      FileRef ref;
      try (FileChannel channel = openStaged(temp)) {
        created = true;
        faults.check(Stage.WRITE);
        CRC32 crc = new CRC32();
        // Format writers may close their stream. The store alone owns the descriptor
        // and must still sync it before the rename, even when a writer calls close.
        OutputStream output =
            new BufferedOutputStream(
                new CheckedOutputStream(Channels.newOutputStream(channel), crc), 32768) {
              @Override
              public void close() throws IOException {
                flush();
              }
            };
        writer.write(output);
        faults.check(Stage.SYNC);
        output.flush();
        finishWrites(channel);
        ref = new FileRef(name, channel.position(), crc.getValue());
      }
      if (ref.size == 0) throw new IOException("Empty segment " + name);
      faults.check(Stage.RENAME);
      Files.move(temp, root.resolve(name), StandardCopyOption.ATOMIC_MOVE);
      created = false;
      staged.add(name);
      forceDirectory(dir);
      return ref;
    } finally {
      if (created) Files.deleteIfExists(temp);
    }
  }

  // SYNC requests synchronous content AND metadata updates. On Windows write-through
  // avoids an extra volume flush per small file. Keep one final fsync on POSIX, where
  // synchronous writes of each individual buffer would penalize large segments.
  private static final boolean WRITE_THROUGH = File.separatorChar == '\\';

  private static FileChannel openStaged(Path temp) throws IOException {
    if (WRITE_THROUGH) {
      return FileChannel.open(
          temp, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE, StandardOpenOption.SYNC);
    }
    return FileChannel.open(temp, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
  }

  private static void finishWrites(FileChannel out) throws IOException {
    if (!WRITE_THROUGH) out.force(true);
  }

  private static void forceDirectory(Path dir) throws IOException {
    // Windows cannot open directory handles with FileChannel.
    if (File.separatorChar == '\\') return;
    try (FileChannel c = FileChannel.open(dir, StandardOpenOption.READ)) {
      c.force(true);
    }
  }

  private void writeAtomic(String name, byte[] data, boolean commit) throws IOException {
    Path temp = root.resolve("manifest-" + UUID.randomUUID() + ".tmp");
    boolean created = false;
    try {
      try (FileChannel out = openStaged(temp)) {
        created = true;
        ByteBuffer buffer = ByteBuffer.wrap(data);
        while (buffer.hasRemaining()) out.write(buffer);
        finishWrites(out);
      }
      if (commit) {
        faults.check(Stage.PUBLISH);
        publishing = true;
      }
      Files.move(
          temp,
          root.resolve(name),
          StandardCopyOption.ATOMIC_MOVE,
          StandardCopyOption.REPLACE_EXISTING);
      created = false;
      forceDirectory(root);
    } finally {
      if (created) Files.deleteIfExists(temp);
    }
  }

  private void preserveCurrent(Manifest old) throws IOException {
    // CURRENT is immutable and already synced. Publish a second directory entry for it.
    // Providers without hard links still get an independently synced atomic copy.
    Path temp = root.resolve("manifest-" + UUID.randomUUID() + ".tmp");
    try {
      Files.createLink(temp, root.resolve(CURRENT));
    } catch (UnsupportedOperationException | IOException unavailable) {
      writeAtomic(PREVIOUS, encode(old), false);
      return;
    }
    try {
      Files.move(
          temp,
          root.resolve(PREVIOUS),
          StandardCopyOption.ATOMIC_MOVE,
          StandardCopyOption.REPLACE_EXISTING);
      forceDirectory(root);
    } finally {
      Files.deleteIfExists(temp);
    }
  }

  public void publish(Manifest old, Manifest next) throws IOException {
    preserveCurrent(old);
    writeAtomic(CURRENT, encode(next), true);
    synchronized (this) {
      publishing = false;
      staged.clear();
      if (previous != null) garbage.addAll(previous.files());
      garbage.removeAll(old.files());
      garbage.removeAll(next.files());
      previous = old;
      collect();
    }
  }

  public synchronized void pin() {
    readers++;
  }

  public synchronized void release() {
    readers--;
    collect();
  }

  private void collect() {
    if (readers != 0) return;
    garbage.removeIf(
        name -> {
          try {
            if (!SEGMENT_PATH.matcher(name).matches()) return false;
            Path file = root.resolve(name);
            if (Files.isSymbolicLink(file.getParent())) return false;
            Files.deleteIfExists(file);
            try {
              Files.deleteIfExists(file.getParent());
            } catch (DirectoryNotEmptyException ignored) {
            }
            return true;
          } catch (IOException e) {
            LoggerFactory.getLogger(ManifestStore.class).warn("Cannot collect {}", name, e);
            return false;
          }
        });
  }
}
