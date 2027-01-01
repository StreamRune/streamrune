package org.streamrune.integration.tck;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.streamrune.core.metrics.MetricNames;
import org.streamrune.core.tracing.TraceAttributes;
import org.streamrune.integration.MisspelledPropertyNames;

/**
 * The configuration keys a set of markdown files names, and the defaults its tables state: what
 * each integration's {@code ConfigurationDocLintTest} holds against its {@link
 * ConfigurationOracle}.
 *
 * <p>A key is named where its dotted form appears ({@code streamrune.outbox.enabled}, in prose, in
 * a table or in a properties listing) or where a YAML listing nests it ({@code streamrune:} then
 * {@code outbox:} then {@code enabled:}). A placeholder segment such as {@code <name>} is part of
 * the key. Meter names ({@link MetricNames}) and span attribute names ({@link TraceAttributes}),
 * which share the {@code streamrune.} prefix, are not keys.
 *
 * <p>A table states a default when its header has a {@code Default} column; the keys of a row are
 * the ones in its {@code Property}, {@code Setting}, {@code Spring}, {@code Quarkus} and {@code
 * Micronaut} cells. The cell is compared after its backticks and bold markers are removed, so it
 * must be written as {@link DefaultRendering} writes the default.
 *
 * <p>The files read are the guides under {@code docs/guide}, the integration's README, and the
 * pages {@link #OTHER_PAGES_LIST} lists, which name keys too. Every name of every file is held to
 * the code ({@link #unknown}, {@link #wrongDefaults}); a key is documented ({@link #undocumented})
 * when a guide or the README names it, where a reader looks a key up.
 */
public final class ConfigurationDocs {

  /**
   * The repository-relative file that lists the pages outside {@code docs/guide} that name
   * configuration keys (the repository's README, the quickstart and the API reference), one
   * repository-relative path per line; a line that starts with {@code #} is a comment. {@code
   * MetricNamesDocLintTest} reads the same list for the meter names, and the root build declares
   * the list and its pages as inputs of every {@code docLintTest} task.
   */
  public static final String OTHER_PAGES_LIST = "gradle/doc-lint-pages.txt";

  /**
   * The main sources of {@code streamrune-integration-api}, repository-relative: the keys the three
   * integrations read through its constants ({@code RequestIdentityPolicy}, {@code
   * SnapshotPurgeSetting} and the other settings) are declared there.
   */
  public static final String INTEGRATION_API_SOURCES =
      "streamrune-integration/streamrune-integration-api/src/main/java";

  /**
   * A {@code streamrune.} name: dot-separated segments of lower-case letters, digits, {@code -} and
   * {@code _}, or a {@code <placeholder>}, optionally ending in {@code .*}. Not preceded by a word
   * character, a dot, a slash, a dash or an at sign, so a package name ({@code
   * org.streamrune.core}), a system property flag ({@code -Dstreamrune.x}) or the domain of an
   * e-mail address is not a name. Its repetitions are possessive: nothing after them can match what
   * they give back, and a possessive repetition does not take a stack frame per segment, so a name
   * of any length is read.
   */
  private static final Pattern NAME =
      Pattern.compile(
          "(?<![\\w.$/@-])streamrune(?:\\.(?:[a-z0-9]++(?:[-_][a-z0-9]++)*+|<[a-z-]++>))++"
              + "(?:\\.\\*)?");

  /** The language of a code fence that opens a YAML block. */
  private static final Pattern YAML_FENCE_LANGUAGE = Pattern.compile("ya?ml");

  /**
   * A Java string literal on one line; group 1 is its content. Its repetitions are possessive, as
   * {@link #NAME}'s are: a run of characters and an escape cannot match the same character, so
   * nothing given back could let the closing quote match, and a literal of any length is read.
   */
  private static final Pattern STRING_LITERAL =
      Pattern.compile("\"([^\"\\\\]*+(?:\\\\.[^\"\\\\]*+)*+)\"");

  /** A YAML mapping key at the start of a line, with its indentation. */
  private static final Pattern YAML_KEY =
      Pattern.compile("^(\\s*)([a-z0-9][a-z0-9_.-]*):(?:\\s|$)");

  private static final Set<String> KEY_COLUMNS =
      Set.of("Property", "Setting", "Spring", "Quarkus", "Micronaut");

  private final Path root;
  private final Map<String, List<String>> files;

  /** The files whose names document a key: the guides and the given README. */
  private final Set<String> referenceFiles;

  private ConfigurationDocs(
      Path root, Map<String, List<String>> files, Set<String> referenceFiles) {
    this.root = root;
    this.files = files;
    this.referenceFiles = referenceFiles;
  }

  /**
   * The pages {@link #OTHER_PAGES_LIST} lists in the repository at {@code root},
   * repository-relative, in the order it lists them.
   *
   * @param root the repository root
   * @return the page paths, repository-relative
   */
  public static List<String> otherPages(Path root) {
    try {
      return Files.readAllLines(root.resolve(OTHER_PAGES_LIST)).stream()
          .map(String::strip)
          .filter(line -> !line.isEmpty() && !line.startsWith("#"))
          .toList();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /**
   * The markdown files under {@code docs/guide} of the repository, the given repository-relative
   * files (an integration's README) and the {@link #otherPages}, read once.
   *
   * @param root the repository root
   * @param moreFiles repository-relative files to read besides the guides, such as an integration's
   *     README
   * @return the documentation read from the repository
   */
  public static ConfigurationDocs read(Path root, String... moreFiles) {
    Map<String, List<String>> files = new LinkedHashMap<>();
    Set<String> referenceFiles = new TreeSet<>();
    try (Stream<Path> guides = Files.walk(root.resolve("docs/guide"))) {
      for (Path guide : guides.filter(p -> p.toString().endsWith(".md")).sorted().toList()) {
        files.put(relative(root, guide), Files.readAllLines(guide));
        referenceFiles.add(relative(root, guide));
      }
      for (String file : moreFiles) {
        files.put(file, Files.readAllLines(root.resolve(file)));
        referenceFiles.add(file);
      }
      for (String page : otherPages(root)) {
        files.put(page, Files.readAllLines(root.resolve(page)));
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return new ConfigurationDocs(root, files, referenceFiles);
  }

  /**
   * Markdown text given directly, by file name; for testing this class. Every file documents the
   * keys it names.
   */
  static ConfigurationDocs of(Map<String, String> markdownByFile) {
    return of(markdownByFile, markdownByFile.keySet());
  }

  /**
   * Markdown text given directly, by file name, of which {@code referenceFiles} document the keys
   * they name; for testing this class.
   */
  static ConfigurationDocs of(Map<String, String> markdownByFile, Set<String> referenceFiles) {
    Map<String, List<String>> files = new LinkedHashMap<>();
    markdownByFile.forEach((name, text) -> files.put(name, List.of(text.split("\n", -1))));
    return new ConfigurationDocs(Path.of("."), files, Set.copyOf(referenceFiles));
  }

  /**
   * The repository root: the nearest directory, from the working directory up, that holds a {@code
   * settings.gradle.kts}.
   *
   * @return the repository root directory
   */
  public static Path repositoryRoot() {
    Path dir = Path.of("").toAbsolutePath();
    while (dir != null && !Files.exists(dir.resolve("settings.gradle.kts"))) {
      dir = dir.getParent();
    }
    if (dir == null) {
      throw new IllegalStateException(
          "no settings.gradle.kts above " + Path.of("").toAbsolutePath());
    }
    return dir;
  }

  /**
   * The repository-relative names of the files read.
   *
   * @return the names, sorted
   */
  public Set<String> fileNames() {
    return new TreeSet<>(files.keySet());
  }

  /**
   * The keys of {@code oracle} that no guide and no given README names, with no placeholder exempt;
   * a key named only on one of the {@link #otherPages} is not documented.
   *
   * @param oracle the configuration keys, with their default values
   * @return the messages of the undocumented keys, one per key
   */
  public List<String> undocumented(Map<String, String> oracle) {
    Set<String> named = new TreeSet<>();
    occurrences().stream()
        .filter(o -> referenceFiles.contains(o.file()))
        .forEach(o -> named.add(o.name()));
    List<String> missing = new ArrayList<>();
    for (Map.Entry<String, String> entry : oracle.entrySet()) {
      if (!named.contains(entry.getKey())) {
        missing.add(entry.getKey() + " (default " + entry.getValue() + ")");
      }
    }
    return missing;
  }

  /**
   * Every {@code streamrune.} name in the files that is neither a key of {@code oracle}, a meter, a
   * span attribute, nor a namespace of keys or meters (a name that a key or a meter continues after
   * a dot, or such a name followed by {@code .*}), as {@code file:line: name}.
   *
   * @param oracle the configuration keys, with their default values
   * @return the problems found, one per unknown name
   */
  public List<String> unknown(Map<String, String> oracle) {
    Set<String> known = new TreeSet<>(oracle.keySet());
    known.addAll(nonConfigurationNames());
    List<String> problems = new ArrayList<>();
    for (Occurrence occurrence : occurrences()) {
      if (!isKnown(occurrence.name(), known)) {
        problems.add(occurrence.where() + ": " + occurrence.name());
      }
    }
    return problems;
  }

  /**
   * Whether {@code name} is one of {@code known} or a namespace of one, with or without {@code .*},
   * or a name whose placeholder segments ({@code <area>}) stand for one segment each of a known key
   * ({@code streamrune.tracing.<area>.enabled} for {@code streamrune.tracing.lock.enabled}).
   */
  private static boolean isKnown(String name, Set<String> known) {
    boolean wildcard = name.endsWith(".*");
    String stem = wildcard ? name.substring(0, name.length() - 2) : name;
    if ((!wildcard && known.contains(name))
        || known.stream().anyMatch(k -> k.startsWith(stem + "."))) {
      return true;
    }
    if (wildcard || !name.contains("<")) {
      return false;
    }
    Pattern pattern =
        Pattern.compile(
            java.util.Arrays.stream(name.split("\\.", -1))
                .map(s -> s.startsWith("<") ? "[^.<>]+" : Pattern.quote(s))
                .collect(java.util.stream.Collectors.joining("\\.")));
    return known.stream().anyMatch(k -> pattern.matcher(k).matches());
  }

  /**
   * Every row of a table with a {@code Default} column whose default differs from the default of a
   * key of {@code oracle} the row names, as {@code file:line: key: the table says X, the code
   * default is Y}.
   *
   * @param oracle the configuration keys, with their default values
   * @return the problems found, one per wrong row
   */
  public List<String> wrongDefaults(Map<String, String> oracle) {
    List<String> problems = new ArrayList<>();
    for (DefaultRow row : defaultRows()) {
      for (String key : row.keys()) {
        String expected = oracle.get(key);
        if (expected != null && !expected.equals(row.stated())) {
          problems.add(
              row.where()
                  + ": "
                  + key
                  + ": the table says '"
                  + row.stated()
                  + "', the code default is '"
                  + expected
                  + "'");
        }
      }
    }
    return problems;
  }

  /**
   * The number of table rows that state the default of a key: proof the tables were found.
   *
   * @return the number of rows that state a default
   */
  public int defaultRowCount() {
    return defaultRows().size();
  }

  /**
   * The keys of {@code oracle} missing from {@code declared}, the keys of an integration's
   * configuration metadata; a key with a placeholder segment is exempt, since metadata cannot
   * declare it.
   *
   * @param declared the keys the metadata declares
   * @param oracle the configuration keys, with their default values
   * @return the messages of the missing keys, one per key
   */
  public static List<String> missingFrom(Set<String> declared, Map<String, String> oracle) {
    List<String> missing = new ArrayList<>();
    for (Map.Entry<String, String> entry : oracle.entrySet()) {
      String key = entry.getKey();
      if (!key.contains("<") && !declared.contains(key)) {
        missing.add(key + " (default " + entry.getValue() + ")");
      }
    }
    return missing;
  }

  /**
   * Every {@code streamrune.} name inside a string literal of the Java sources under {@code
   * sourceRoot} that is not a key of {@code oracle}, a meter, a span attribute or a namespace of
   * them, as {@code file:line: name}: a key the integration reads in code that the oracle does not
   * know. The names {@code MisspelledPropertyNames.OTHER_NAMES} lists, which the integrations look
   * up only to refuse them, are not keys and are not reported. Comment lines (starting with {@code
   * //}, {@code /*} or {@code *}) are skipped.
   *
   * @param sourceRoot the {@code src/main/java} directory to scan
   * @param oracle the configuration keys, with their default values
   * @return the problems found, one per unknown name
   */
  public static List<String> unknownInJavaSources(Path sourceRoot, Map<String, String> oracle) {
    Set<String> known = new TreeSet<>(oracle.keySet());
    known.addAll(nonConfigurationNames());
    known.addAll(MisspelledPropertyNames.OTHER_NAMES.keySet());
    List<String> problems = new ArrayList<>();
    try (Stream<Path> sources = Files.walk(sourceRoot)) {
      for (Path source : sources.filter(p -> p.toString().endsWith(".java")).sorted().toList()) {
        List<String> lines = Files.readAllLines(source);
        for (int i = 0; i < lines.size(); i++) {
          String code = lines.get(i).strip();
          if (code.startsWith("//") || code.startsWith("/*") || code.startsWith("*")) {
            continue;
          }
          Matcher literal = STRING_LITERAL.matcher(code);
          while (literal.find()) {
            Matcher name = NAME.matcher(literal.group(1));
            while (name.find()) {
              if (!isKnown(name.group(), known)) {
                problems.add(relative(sourceRoot, source) + ":" + (i + 1) + ": " + name.group());
              }
            }
          }
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return problems;
  }

  /**
   * The names of the top-level types declared in the Java sources under {@code sourceRoot}, a
   * {@code src/main/java} directory: what an integration's test loads, with their nested types, to
   * read the annotations its framework reads.
   *
   * @param sourceRoot the {@code src/main/java} directory to read
   * @return the names of the top-level types
   */
  public static List<String> typesDeclaredIn(Path sourceRoot) {
    List<String> types = new ArrayList<>();
    try (Stream<Path> sources = Files.walk(sourceRoot)) {
      for (Path source : sources.filter(p -> p.toString().endsWith(".java")).sorted().toList()) {
        String name = relative(sourceRoot, source);
        if (!name.endsWith("module-info.java") && !name.endsWith("package-info.java")) {
          types.add(name.substring(0, name.length() - ".java".length()).replace('/', '.'));
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return types;
  }

  /**
   * The keys a Spring or Micronaut configuration metadata file declares ({@code
   * properties[].name}), each with the {@code defaultValue} it states, rendered as {@link
   * DefaultRendering} writes it: for a {@code java.time.Duration} key the value is read in the
   * short form ({@code 5s}, {@code 7d}, {@code 500ms}) or in ISO-8601 ({@code PT5M}); any other
   * value is its JSON text, and a key that states none has {@link DefaultRendering#NONE}.
   *
   * @param json the configuration metadata file, as a stream
   * @return the declared keys, each with its stated default
   */
  public static Map<String, String> metadataDefaults(InputStream json) {
    Map<String, String> defaults = new TreeMap<>();
    try (json) {
      JsonNode root = new ObjectMapper().readTree(json);
      for (JsonNode property : root.path("properties")) {
        defaults.put(property.path("name").asText(), statedDefault(property));
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return defaults;
  }

  /**
   * Every key of {@code metadata}, an integration's configuration metadata as {@link
   * #metadataDefaults} reads it, that {@code oracle} does not know or whose stated default differs
   * from the oracle's, as {@code key: …}. The keys the metadata leaves out are {@link
   * #missingFrom}'s.
   *
   * @param metadata the declared keys and their stated defaults, as {@link #metadataDefaults} reads
   *     them
   * @param oracle the configuration keys, with their default values
   * @return the problems found, one per key
   */
  public static List<String> wrongMetadata(
      Map<String, String> metadata, Map<String, String> oracle) {
    List<String> problems = new ArrayList<>();
    metadata.forEach(
        (key, stated) -> {
          String expected = oracle.get(key);
          if (expected == null) {
            problems.add(key + ": declared, but the code neither binds nor reads it");
          } else if (!expected.equals(stated)) {
            problems.add(
                key
                    + ": the metadata says '"
                    + stated
                    + "', the code default is '"
                    + expected
                    + "'");
          }
        });
    return problems;
  }

  /** A duration in the short form: an integer and one of the units the integrations accept. */
  private static final Pattern SHORT_DURATION = Pattern.compile("(-?\\d+)(ns|us|ms|s|m|h|d)");

  private static String statedDefault(JsonNode property) {
    JsonNode value = property.path("defaultValue");
    if (value.isMissingNode() || value.isNull()) {
      return DefaultRendering.NONE;
    }
    if (value.isArray()) {
      List<String> elements = new ArrayList<>();
      value.forEach(element -> elements.add(element.asText()));
      return DefaultRendering.render(elements);
    }
    String text = value.asText();
    if ("java.time.Duration".equals(property.path("type").asText())) {
      Duration duration = duration(text);
      if (duration != null) {
        return DefaultRendering.render(duration);
      }
    }
    return DefaultRendering.render(text);
  }

  /** {@code text} read as a duration in the short form or in ISO-8601, or null if it is neither. */
  private static Duration duration(String text) {
    Matcher shortForm = SHORT_DURATION.matcher(text);
    if (shortForm.matches()) {
      long amount = Long.parseLong(shortForm.group(1));
      return switch (shortForm.group(2)) {
        case "ns" -> Duration.ofNanos(amount);
        case "us" -> Duration.ofNanos(amount * 1_000);
        case "ms" -> Duration.ofMillis(amount);
        case "s" -> Duration.ofSeconds(amount);
        case "m" -> Duration.ofMinutes(amount);
        case "h" -> Duration.ofHours(amount);
        default -> Duration.ofDays(amount);
      };
    }
    try {
      return Duration.parse(text);
    } catch (DateTimeParseException _) {
      return null;
    }
  }

  /**
   * The {@code streamrune.} names that are not configuration keys: every meter of {@link
   * MetricNames} and every span attribute of {@link TraceAttributes}.
   */
  static Set<String> nonConfigurationNames() {
    Set<String> names = new TreeSet<>();
    for (Field field : MetricNames.class.getFields()) {
      if (Modifier.isStatic(field.getModifiers()) && field.getType() == String.class) {
        names.add((String) staticValue(field));
      }
    }
    for (Field field : TraceAttributes.class.getFields()) {
      if (Modifier.isStatic(field.getModifiers()) && field.getType() == String.class) {
        names.add((String) staticValue(field));
      }
    }
    return names;
  }

  private static Object staticValue(Field field) {
    try {
      return field.get(null);
    } catch (IllegalAccessException e) {
      throw new IllegalStateException(e);
    }
  }

  /** A name at a place: {@code where} is {@code file:line}. */
  record Occurrence(String name, String file, String where) {}

  /** A table row that states a default for {@code keys}. */
  record DefaultRow(List<String> keys, String stated, String where) {}

  /** Every name in every file, dotted or nested in a YAML listing, in file order. */
  List<Occurrence> occurrences() {
    List<Occurrence> occurrences = new ArrayList<>();
    files.forEach(
        (file, lines) -> {
          boolean inYaml = false;
          Deque<Map.Entry<Integer, String>> path = new ArrayDeque<>();
          for (int i = 0; i < lines.size(); i++) {
            String line = lines.get(i);
            String where = file + ":" + (i + 1);
            String fence = line.strip();
            if (fence.startsWith("```") || fence.startsWith("~~~")) {
              inYaml = !inYaml && YAML_FENCE_LANGUAGE.matcher(fence.substring(3).strip()).matches();
              path.clear();
              continue;
            }
            Matcher name = NAME.matcher(line);
            while (name.find()) {
              occurrences.add(new Occurrence(name.group(), file, where));
            }
            if (inYaml) {
              yamlKey(line, path)
                  .ifPresent(key -> occurrences.add(new Occurrence(key, file, where)));
            }
          }
        });
    return occurrences;
  }

  /**
   * The dotted key a YAML line declares under the mapping keys above it, when it is a {@code
   * streamrune} key; {@code path} carries the enclosing keys and their indentation from line to
   * line.
   */
  private static java.util.Optional<String> yamlKey(
      String line, Deque<Map.Entry<Integer, String>> path) {
    Matcher key = YAML_KEY.matcher(line);
    if (!key.find()) {
      return java.util.Optional.empty();
    }
    int indent = key.group(1).length();
    while (!path.isEmpty() && path.peekLast().getKey() >= indent) {
      path.removeLast();
    }
    path.addLast(Map.entry(indent, key.group(2)));
    String dotted = String.join(".", path.stream().map(Map.Entry::getValue).toList());
    return dotted.startsWith("streamrune.")
        ? java.util.Optional.of(dotted)
        : java.util.Optional.empty();
  }

  /** Every row of every table that has a {@code Default} column and names a key in a key cell. */
  List<DefaultRow> defaultRows() {
    List<DefaultRow> rows = new ArrayList<>();
    files.forEach((file, lines) -> addDefaultRows(file, lines, rows));
    return rows;
  }

  /** The {@linkplain #defaultRows default rows} of one file's tables, added to {@code rows}. */
  private static void addDefaultRows(String file, List<String> lines, List<DefaultRow> rows) {
    List<String> header = null;
    for (int i = 0; i < lines.size(); i++) {
      String line = lines.get(i).strip();
      if (!line.startsWith("|")) {
        header = null;
        continue;
      }
      List<String> cells = cells(line);
      if (header == null) {
        header = cells;
        continue;
      }
      DefaultRow row = defaultRow(header, cells, file, i + 1);
      if (row != null) {
        rows.add(row);
      }
    }
  }

  /**
   * The default row a table row under {@code header} states, or {@code null} when it is the
   * delimiter row, has no {@code Default} cell, or names no key in a key cell.
   */
  private static DefaultRow defaultRow(
      List<String> header, List<String> cells, String file, int lineNumber) {
    if (cells.stream().allMatch(c -> c.matches(":?-+:?"))) {
      return null;
    }
    int defaultColumn = header.indexOf("Default");
    if (defaultColumn < 0 || defaultColumn >= cells.size()) {
      return null;
    }
    List<String> keys = keysInKeyCells(header, cells);
    if (keys.isEmpty()) {
      return null;
    }
    String stated = cells.get(defaultColumn).replace("`", "").replace("**", "").strip();
    return new DefaultRow(keys, stated, file + ":" + lineNumber);
  }

  /** The distinct keys the key cells of a table row name, in the order they appear. */
  private static List<String> keysInKeyCells(List<String> header, List<String> cells) {
    List<String> keys = new ArrayList<>();
    for (int c = 0; c < Math.min(header.size(), cells.size()); c++) {
      if (KEY_COLUMNS.contains(header.get(c))) {
        Matcher name = NAME.matcher(cells.get(c));
        while (name.find()) {
          if (!keys.contains(name.group())) {
            keys.add(name.group());
          }
        }
      }
    }
    return keys;
  }

  private static List<String> cells(String row) {
    String inner =
        row.substring(1, row.endsWith("|") && row.length() > 1 ? row.length() - 1 : row.length());
    List<String> cells = new ArrayList<>();
    for (String cell : inner.split("\\|", -1)) {
      cells.add(cell.strip());
    }
    return cells;
  }

  private static String relative(Path root, Path file) {
    return root.relativize(file).toString().replace('\\', '/');
  }

  /**
   * The repository root the files were read from.
   *
   * @return the repository root
   */
  public Path root() {
    return root;
  }
}
