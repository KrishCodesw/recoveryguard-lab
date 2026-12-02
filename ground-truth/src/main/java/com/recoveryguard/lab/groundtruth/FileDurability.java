package com.recoveryguard.lab.groundtruth;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

final class FileDurability {
    private FileDurability() {
    }

    // Windows does not allow a directory to be reopened as a FileChannel for the
    // read-and-force pattern POSIX file systems use to fsync directory entries:
    // CreateFile on a directory without FILE_FLAG_BACKUP_SEMANTICS returns
    // ERROR_ACCESS_DENIED, which the JDK surfaces as AccessDeniedException. The
    // directory fsync steps are therefore skipped on Windows; the OS still
    // flushes directory metadata through its normal buffer management.
    private static final boolean IS_WINDOWS =
            System.getProperty("os.name", "").toLowerCase().contains("win");

    static void createDirectories(Path directory) throws IOException {
        Path absolute = directory.toAbsolutePath().normalize();
        List<Path> missing = new ArrayList<>();

        for (Path current = absolute; current != null && !Files.exists(current); current = current.getParent()) {
            missing.add(current);
        }

        Files.createDirectories(absolute);

        if (IS_WINDOWS) {
            return;
        }

        // Persist each new directory entry in its parent, from the highest new directory downward.
        Collections.reverse(missing);
        for (Path createdDirectory : missing) {
            Path parent = createdDirectory.getParent();
            if (parent != null) {
                forceDirectory(parent);
            }
        }
    }

    static void forceDirectory(Path directory) throws IOException {
        if (IS_WINDOWS) {
            return;
        }
        try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ)) {
            channel.force(true);
        } catch (UnsupportedOperationException exception) {
            throw new IOException("The filesystem does not support directory synchronization: " + directory,
                    exception);
        }
    }
}
