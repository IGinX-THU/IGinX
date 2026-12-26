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
package cn.edu.tsinghua.iginx.filesystem.struct.lsm.external;

import cn.edu.tsinghua.iginx.auth.FilePermissionManager;
import cn.edu.tsinghua.iginx.auth.entity.FileAccessType;
import cn.edu.tsinghua.iginx.auth.utils.FilePermissionRuleNameFilters;
import cn.edu.tsinghua.iginx.engine.physical.exception.PhysicalException;
import cn.edu.tsinghua.iginx.engine.shared.data.read.*;
import cn.edu.tsinghua.iginx.engine.shared.data.write.DataView;
import cn.edu.tsinghua.iginx.engine.shared.operator.filter.*;
import cn.edu.tsinghua.iginx.filesystem.common.*;
import cn.edu.tsinghua.iginx.filesystem.format.*;
import cn.edu.tsinghua.iginx.filesystem.format.raw.RawFormat;
import cn.edu.tsinghua.iginx.filesystem.struct.DataTarget;
import cn.edu.tsinghua.iginx.filesystem.struct.FileManager;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.FileLsmReadOnlyManager;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.ScanExecutor;
import cn.edu.tsinghua.iginx.filesystem.struct.lsm.db.storage.manifest.ManifestStore.Catalog;
import cn.edu.tsinghua.iginx.filesystem.thrift.DataBoundary;
import cn.edu.tsinghua.iginx.metadata.entity.KeyInterval;
import cn.edu.tsinghua.iginx.thrift.*;
import cn.edu.tsinghua.iginx.utils.StringUtils;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import java.io.*;
import java.nio.file.*;
import java.util.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * EXTERNAL discovery is separate from execution: metadata readers are closed immediately and file
 * cursors are opened only when the merge needs them.
 */
final class ExternalManager implements FileManager {
  private static final Logger LOG = LoggerFactory.getLogger(ExternalManager.class);
  private final Path root;
  private final String prefix;
  private final FileTreeConfig config;
  private final LibraryDetector libraries = new LibraryDetector();
  private final FilePermissionManager.Checker permissions =
      FilePermissionManager.getInstance()
          .getChecker(
              null,
              FilePermissionRuleNameFilters.filesystemRulesWithDefault(),
              FileAccessType.READ);

  ExternalManager(Path path, FileTreeConfig config) throws IOException {
    root = path.toRealPath();
    this.config = config;
    if (!allowed(path)) throw new IOException("No READ permission for " + path);
    String name = path.toAbsolutePath().normalize().getFileName().toString();
    prefix =
        config.prefix == null || name.equals(config.prefix)
            ? IginxPaths.get(path.getFileName(), config.dot)
            : config.prefix;
  }

  private boolean allowed(Path entry) throws IOException {
    Path real = entry.toRealPath();
    return real.startsWith(root)
        && permissions.normalize(entry.toString()).isPresent()
        && permissions.normalize(real.toString()).isPresent();
  }

  private List<Path> children(Path dir) throws IOException {
    List<Path> paths = new ArrayList<>();
    try (DirectoryStream<Path> entries = Files.newDirectoryStream(dir)) {
      for (Path path : entries) {
        if (path.getFileName().toString().startsWith(".") || Files.isHidden(path)) continue;
        try {
          if (allowed(path)) {
            paths.add(path);
            continue;
          }
        } catch (NoSuchFileException | FileSystemLoopException ignored) {
        }
        LOG.warn("Skipping inaccessible or out-of-root filesystem entry {}", path);
      }
    }
    Collections.sort(paths);
    return paths;
  }

  private String child(String parent, Path path) {
    return IginxPaths.join(parent, IginxPaths.get(path.getFileName(), config.dot));
  }

  @Override
  public DataBoundary getBoundary(String requested) throws IOException {
    if (requested != null
        && !requested.equals(prefix)
        && !requested.startsWith(prefix + ".")
        && !prefix.startsWith(requested + ".")) return new DataBoundary();
    String first = prefix, last = prefix;
    if (config.boundary_level == 1 && Files.isDirectory(root)) {
      Path dir = root;
      String current = prefix;
      Set<Path> ancestors = new HashSet<>();
      while (requested != null && requested.startsWith(current + ".") && Files.isDirectory(dir)) {
        if (!ancestors.add(dir.toRealPath())) return new DataBoundary();
        Path matched = null;
        for (Path path : children(dir)) {
          String name = child(current, path);
          if (requested.equals(name) || requested.startsWith(name + ".")) {
            matched = path;
            break;
          }
        }
        if (matched == null) return new DataBoundary();
        current = child(current, matched);
        dir = matched;
      }
      TreeSet<String> names = new TreeSet<>();
      if (Files.isDirectory(dir)) {
        for (Path path : children(dir)) {
          try {
            Catalog catalog = libraries.detect(path);
            if (catalog == null) names.add(child(current, path));
            else for (String field : catalog.paths()) names.add(IginxPaths.join(current, field));
          } catch (IOException e) {
            unreadable(path, e);
          }
        }
      } else names.add(current);
      if (names.isEmpty()) return new DataBoundary();
      first = names.first();
      last = names.last();
    }
    KeyInterval keys = KeyInterval.getDefaultKeyInterval();
    DataBoundary result = new DataBoundary(keys.getStartKey(), keys.getEndKey());
    result.setStartColumn(first);
    result.setEndColumn(StringUtils.nextString(last));
    return result;
  }

  // Quoted SQL identifiers may contain literal backslashes. Match the same escaping
  // used by child() without changing the returned column names or resolving new paths.
  private static List<String> externalPatterns(Collection<String> input) {
    Set<String> result = new LinkedHashSet<>(input);
    for (String pattern : input) {
      if (pattern.indexOf('\\') >= 0) {
        result.add(IginxPaths.join(IginxPaths.split(pattern)));
      }
    }
    return new ArrayList<>(result);
  }

  private final class Plan {
    final DataTarget target;
    final List<String> outputPatterns;
    final List<String> patterns;
    final Set<Field> selected = new LinkedHashSet<>(), output = new LinkedHashSet<>();
    final List<ScanExecutor.Opener> sources = new ArrayList<>();
    final Filter keys;
    final boolean schemaOnly;

    Plan(DataTarget target) {
      this.target = target;
      outputPatterns = externalPatterns(Patterns.nonNull(target.getPatterns()));
      patterns = new ArrayList<>(outputPatterns);
      schemaOnly = Filters.isFalse(target.getFilter());
      if (!schemaOnly && !Filters.isTrue(target.getFilter()))
        patterns.addAll(externalPatterns(Filters.getPaths(target.getFilter())));
      keys = Filters.superSet(target.getFilter(), Filters.nonKeyFilter());
    }

    void add(Field field) {
      selected.add(field);
      if (Patterns.match(outputPatterns, field.getName())) output.add(field);
    }

    void walk(Path path, String name, Set<Path> ancestors) throws IOException {
      if (Thread.currentThread().isInterrupted())
        throw new InterruptedIOException("EXTERNAL discovery interrupted");
      if (!Files.isDirectory(path)) {
        if (Files.isRegularFile(path)) file(path, name);
        return;
      }
      Path real = path.toRealPath();
      if (!ancestors.add(real)) return;
      try {
        List<Path> children = children(path);
        if (children.isEmpty() && schemaOnly && Patterns.match(patterns, name))
          add(new Field(name, DataType.BINARY));
        for (Path entry : children) {
          String next = child(name, entry);
          try {
            // Managed units expose columns under the parent, not under their directory name.
            Catalog catalog = libraries.detect(entry);
            if (catalog != null) {
              for (String field : catalog.paths()) {
                if (Patterns.match(patterns, IginxPaths.join(name, field))) {
                  managed(new FileLsmReadOnlyManager(entry), name, entry);
                  break;
                }
              }
              continue;
            }
            if (Patterns.startsWith(patterns, next) || Patterns.match(patterns, next))
              walk(entry, next, ancestors);
          } catch (Exception e) {
            unreadable(entry, e);
          }
        }
      } finally {
        ancestors.remove(real);
      }
    }

    void file(Path path, String name) throws IOException {
      String filename = path.getFileName().toString();
      int dot = filename.lastIndexOf('.');
      FileFormat format =
          FileFormatManager.getInstance()
              .getByExtension(dot < 0 ? null : filename.substring(dot + 1), RawFormat.INSTANCE);
      Config options = config.formats.getOrDefault(format.getName(), ConfigFactory.empty());
      Map<String, DataType> schema;
      try (FileFormat.Reader reader = format.newReader(name, path, options)) {
        schema = reader.find(patterns);
      }
      schema.forEach((n, t) -> add(new Field(n, t)));
      if (schemaOnly || schema.isEmpty()) return;
      List<String> fields = new ArrayList<>(schema.keySet());
      sources.add(
          () ->
              new ExternalRows(
                  path,
                  "SKIP".equals(config.unreadable),
                  sources.size() > 16,
                  () -> {
                    if (!allowed(path)) throw new IOException("READ access denied: " + path);
                    try (FileFormat.Reader reader = format.newReader(name, path, options)) {
                      return reader.read(fields, keys);
                    }
                  }));
    }

    void managed(FileLsmReadOnlyManager library, String parent, Path unit) throws IOException {
      List<Field> mapped = new ArrayList<>();
      List<String> raw = new ArrayList<>();
      try (RowStream rows =
          library.query(new DataTarget(new BoolFilter(false), null, target.getTagFilter()), null)) {
        for (Field f : rows.getHeader().getFields()) {
          String n = IginxPaths.join(parent, f.getName());
          if (Patterns.match(patterns, n)) {
            Field field = new Field(n, f.getType(), f.getTags());
            add(field);
            mapped.add(field);
            raw.add(f.getName());
          }
        }
      } catch (PhysicalException e) {
        throw new IOException(e);
      }
      if (schemaOnly || mapped.isEmpty()) {
        library.close();
        return;
      }
      sources.add(
          () ->
              new ExternalRows(
                  unit,
                  "SKIP".equals(config.unreadable),
                  sources.size() > 16,
                  () -> {
                    RowStream rows =
                        library.query(new DataTarget(keys, raw, target.getTagFilter()), null);
                    Header header = new Header(Field.KEY, mapped);
                    return new RowStream() {
                      @Override
                      public Header getHeader() {
                        return header;
                      }

                      @Override
                      public boolean hasNext() throws PhysicalException {
                        return rows.hasNext();
                      }

                      @Override
                      public Row next() throws PhysicalException {
                        Row row = rows.next();
                        return new Row(header, row.getKey(), row.getValues());
                      }

                      @Override
                      public void close() throws PhysicalException {
                        rows.close();
                      }
                    };
                  }));
    }

    RowStream run() throws IOException {
      try {
        walk(root, prefix, new HashSet<>());
      } catch (Exception e) {
        unreadable(root, e);
      }
      List<Field> fields = new ArrayList<>(output);
      if (schemaOnly || fields.isEmpty()) return RowStreams.empty(new Header(Field.KEY, fields));
      ScanExecutor scan =
          new ScanExecutor(new ArrayList<>(selected), fields, target.getFilter(), false, () -> {});
      for (ScanExecutor.Opener opener : sources) scan.add(Long.MIN_VALUE, opener);
      return scan;
    }
  }

  private void unreadable(Path path, Exception e) throws IOException {
    if (!"SKIP".equals(config.unreadable) || Thread.currentThread().isInterrupted())
      throw new IOException("Cannot read " + path + ": " + e.getMessage(), e);
    LOG.warn("Skipping unreadable file {}", path, e);
  }

  @Override
  public RowStream query(DataTarget target, AggregateType aggregate) throws IOException {
    if (aggregate != null) throw new IOException("Unsupported external aggregate " + aggregate);
    return new Plan(target).run();
  }

  @Override
  public void delete(DataTarget target) throws IOException {
    throw new IOException("Read only");
  }

  @Override
  public void insert(DataView data) throws IOException {
    throw new IOException("Read only");
  }

  @Override
  public void close() {}
}
