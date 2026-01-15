/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.nifi.processors.unrar;

import net.sf.sevenzipjbinding.IInArchive;
import net.sf.sevenzipjbinding.IInStream;
import net.sf.sevenzipjbinding.SevenZip;
import net.sf.sevenzipjbinding.impl.RandomAccessFileInStream;
import net.sf.sevenzipjbinding.simple.ISimpleInArchive;
import net.sf.sevenzipjbinding.simple.ISimpleInArchiveItem;
import net.sf.sevenzipjbinding.util.ByteArrayStream;
import org.apache.nifi.annotation.behavior.InputRequirement;
import org.apache.nifi.annotation.behavior.InputRequirement.Requirement;
import org.apache.nifi.annotation.behavior.ReadsAttribute;
import org.apache.nifi.annotation.behavior.SideEffectFree;
import org.apache.nifi.annotation.behavior.SupportsBatching;
import org.apache.nifi.annotation.behavior.WritesAttribute;
import org.apache.nifi.annotation.behavior.WritesAttributes;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.flowfile.attributes.CoreAttributes;
import org.apache.nifi.logging.ComponentLog;
import org.apache.nifi.processor.AbstractProcessor;
import org.apache.nifi.processor.DataUnit;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.processor.Relationship;
import org.apache.nifi.processor.exception.ProcessException;
import org.apache.nifi.processor.util.StandardValidators;
import org.apache.nifi.stream.io.StreamUtils;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

@SideEffectFree
@SupportsBatching
@InputRequirement(Requirement.INPUT_REQUIRED)
@Tags({"rar", "unpack", "archive", "extract"})
@CapabilityDescription("Unpacks RAR archives (including RAR5) and emits each contained file as a separate FlowFile. "
        + "Uses 7-Zip binding for extraction. Archives smaller than the configured threshold are processed in memory; "
        + "larger archives use a temporary file to avoid excessive heap usage.")
@ReadsAttribute(attribute = "filename", description = "The filename of the incoming RAR archive")
@WritesAttributes({
    @WritesAttribute(attribute = "mime.type", description = "Set to application/octet-stream for unpacked files"),
    @WritesAttribute(attribute = "fragment.identifier", description = "All unpacked FlowFiles from the same archive share this UUID"),
    @WritesAttribute(attribute = "fragment.index", description = "One-up number indicating ordering of unpacked files"),
    @WritesAttribute(attribute = "fragment.count", description = "Total number of files unpacked from the archive"),
    @WritesAttribute(attribute = "segment.original.filename", description = "Filename of the original RAR archive"),
    @WritesAttribute(attribute = "file.lastModifiedTime", description = "Last modified time of the unpacked file"),
    @WritesAttribute(attribute = "file.size", description = "Uncompressed size of the unpacked file")
})
public class UnpackRar extends AbstractProcessor {

    public static final String FRAGMENT_ID = "fragment.identifier";
    public static final String FRAGMENT_INDEX = "fragment.index";
    public static final String FRAGMENT_COUNT = "fragment.count";
    public static final String SEGMENT_ORIGINAL_FILENAME = "segment.original.filename";
    public static final String FILE_LAST_MODIFIED_TIME = "file.lastModifiedTime";
    public static final String FILE_SIZE = "file.size";
    public static final String OCTET_STREAM = "application/octet-stream";

    private static final String DATE_FORMAT = "yyyy-MM-dd'T'HH:mm:ssZ";
    private static final DateTimeFormatter DATE_FORMATTER = DateTimeFormatter.ofPattern(DATE_FORMAT)
            .withZone(ZoneId.systemDefault());

    public static final PropertyDescriptor MAX_MEMORY_SIZE = new PropertyDescriptor.Builder()
            .name("max-memory-size")
            .displayName("Max Memory Size")
            .description("The maximum size of RAR archive to process entirely in memory. Archives larger than this "
                    + "threshold will be written to a temporary file before extraction to avoid excessive heap usage. "
                    + "Set to 0 to always use temporary files.")
            .required(true)
            .defaultValue("64 MB")
            .addValidator(StandardValidators.DATA_SIZE_VALIDATOR)
            .build();

    public static final Relationship REL_SUCCESS = new Relationship.Builder()
            .name("success")
            .description("Unpacked FlowFiles are sent to this relationship")
            .build();

    public static final Relationship REL_ORIGINAL = new Relationship.Builder()
            .name("original")
            .description("The original RAR archive is sent here after successful unpacking")
            .build();

    public static final Relationship REL_FAILURE = new Relationship.Builder()
            .name("failure")
            .description("The original FlowFile is sent here if unpacking fails")
            .build();

    private static final Set<Relationship> RELATIONSHIPS = Set.of(REL_SUCCESS, REL_ORIGINAL, REL_FAILURE);
    private static final List<PropertyDescriptor> PROPERTY_DESCRIPTORS = List.of(MAX_MEMORY_SIZE);
    private static final AtomicBoolean SEVEN_ZIP_INITIALIZED = new AtomicBoolean(false);

    private void initSevenZip() throws Exception {
        if (SEVEN_ZIP_INITIALIZED.compareAndSet(false, true)) {
            try {
                SevenZip.initSevenZipFromPlatformJAR();
            } catch (final Exception e) {
                // Handle case where native library was already loaded by a previous classloader
                // (e.g., after NAR hot-reload). Check if 7-Zip is actually usable.
                final String message = e.getMessage();
                final Throwable cause = e.getCause();
                final boolean alreadyLoaded = (cause instanceof UnsatisfiedLinkError
                        && cause.getMessage() != null
                        && cause.getMessage().contains("already loaded"));

                if (!alreadyLoaded) {
                    SEVEN_ZIP_INITIALIZED.set(false);
                    throw e;
                }
                // Library already loaded - this is fine, we can proceed
                getLogger().info("7-Zip native library already loaded from previous classloader");
            }
        }
    }

    @Override
    public Set<Relationship> getRelationships() {
        return RELATIONSHIPS;
    }

    @Override
    protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return PROPERTY_DESCRIPTORS;
    }

    @Override
    public void onTrigger(final ProcessContext context, final ProcessSession session) throws ProcessException {
        FlowFile flowFile = session.get();
        if (flowFile == null) {
            return;
        }

        final ComponentLog logger = getLogger();
        final String fragmentId = UUID.randomUUID().toString();
        final List<FlowFile> unpacked = new ArrayList<>();
        final long maxMemoryBytes = context.getProperty(MAX_MEMORY_SIZE).asDataSize(DataUnit.B).longValue();
        final boolean useMemory = flowFile.getSize() <= maxMemoryBytes;

        Path tempFile = null;
        try {
            // Initialize 7-Zip native libraries
            initSevenZip();

            // Create appropriate stream based on file size
            final IInStream inStream;
            final RandomAccessFile raf;

            if (useMemory) {
                logger.debug("Processing {} in memory ({} bytes)", flowFile, flowFile.getSize());
                final byte[] archiveBytes = readFlowFileToByteArray(session, flowFile);
                inStream = new ByteArrayStream(archiveBytes, false);
                raf = null;
            } else {
                logger.debug("Processing {} via temp file ({} bytes exceeds {} byte threshold)",
                        flowFile, flowFile.getSize(), maxMemoryBytes);
                tempFile = Files.createTempFile("nifi-unrar-", ".rar");
                Files.delete(tempFile);
                session.exportTo(flowFile, tempFile, false);
                raf = new RandomAccessFile(tempFile.toFile(), "r");
                inStream = new RandomAccessFileInStream(raf);
            }

            try (IInArchive archive = SevenZip.openInArchive(null, inStream)) {
                final ISimpleInArchive simpleArchive = archive.getSimpleInterface();
                final ISimpleInArchiveItem[] items = simpleArchive.getArchiveItems();

                int fragmentIndex = 0;
                for (final ISimpleInArchiveItem item : items) {
                    if (item.isFolder()) {
                        continue;
                    }

                    final String itemPath = item.getPath();
                    if (itemPath == null || itemPath.isEmpty()) {
                        continue;
                    }

                    fragmentIndex++;
                    final int currentIndex = fragmentIndex;

                    FlowFile unpackedFile = session.create(flowFile);
                    final Map<String, String> attributes = new HashMap<>();

                    // Set filename and path attributes
                    final File file = new File(itemPath);
                    attributes.put(CoreAttributes.FILENAME.key(), file.getName());
                    final String parentPath = file.getParent() == null ? "/" : file.getParent() + "/";
                    attributes.put(CoreAttributes.PATH.key(), parentPath);
                    attributes.put(CoreAttributes.MIME_TYPE.key(), OCTET_STREAM);

                    // Set fragment attributes
                    attributes.put(FRAGMENT_ID, fragmentId);
                    attributes.put(FRAGMENT_INDEX, String.valueOf(currentIndex));

                    // Set file metadata
                    final Long size = item.getSize();
                    if (size != null) {
                        attributes.put(FILE_SIZE, String.valueOf(size));
                    }

                    final Date lastModified = item.getLastWriteTime();
                    if (lastModified != null) {
                        final Instant instant = lastModified.toInstant();
                        attributes.put(FILE_LAST_MODIFIED_TIME, DATE_FORMATTER.format(instant));
                    }

                    unpackedFile = session.putAllAttributes(unpackedFile, attributes);

                    // Extract content
                    unpackedFile = session.write(unpackedFile, (OutputStream out) -> {
                        try {
                            item.extractSlow(data -> {
                                try {
                                    out.write(data);
                                    return data.length;
                                } catch (IOException e) {
                                    throw new RuntimeException("Failed to write extracted data", e);
                                }
                            });
                        } catch (Exception e) {
                            throw new RuntimeException("Failed to extract item: " + itemPath, e);
                        }
                    });

                    unpacked.add(unpackedFile);
                }
            } finally {
                // Close RandomAccessFile if used
                if (raf != null) {
                    try {
                        raf.close();
                    } catch (IOException e) {
                        logger.warn("Failed to close RandomAccessFile", e);
                    }
                }
                // Close ByteArrayStream if used (implements Closeable)
                if (inStream instanceof ByteArrayStream) {
                    try {
                        ((ByteArrayStream) inStream).close();
                    } catch (IOException e) {
                        logger.warn("Failed to close ByteArrayStream", e);
                    }
                }
            }

            if (unpacked.isEmpty()) {
                logger.error("RAR archive {} contained no files; routing to failure", flowFile);
                session.transfer(flowFile, REL_FAILURE);
                return;
            }

            // Add fragment count to all unpacked files
            final int totalCount = unpacked.size();
            final String originalFilename = getOriginalFilename(flowFile);
            final List<FlowFile> finalUnpacked = new ArrayList<>();
            for (FlowFile ff : unpacked) {
                ff = session.putAttribute(ff, FRAGMENT_COUNT, String.valueOf(totalCount));
                ff = session.putAttribute(ff, SEGMENT_ORIGINAL_FILENAME, originalFilename);
                finalUnpacked.add(ff);
            }

            session.transfer(finalUnpacked, REL_SUCCESS);
            session.transfer(flowFile, REL_ORIGINAL);
            session.getProvenanceReporter().fork(flowFile, finalUnpacked);
            logger.info("Unpacked {} into {} files ({})", flowFile, totalCount, useMemory ? "in-memory" : "temp-file");

        } catch (final Exception e) {
            logger.error("Failed to unpack RAR archive {}; routing to failure", flowFile, e);
            session.transfer(flowFile, REL_FAILURE);
            session.remove(unpacked);
        } finally {
            // Clean up temp file if used
            if (tempFile != null) {
                try {
                    Files.deleteIfExists(tempFile);
                } catch (IOException e) {
                    logger.warn("Failed to delete temporary file: {}", tempFile, e);
                }
            }
        }
    }

    private byte[] readFlowFileToByteArray(final ProcessSession session, final FlowFile flowFile) {
        final ByteArrayOutputStream baos = new ByteArrayOutputStream((int) flowFile.getSize());
        session.read(flowFile, inputStream -> StreamUtils.copy(inputStream, baos));
        return baos.toByteArray();
    }

    private String getOriginalFilename(final FlowFile flowFile) {
        String filename = flowFile.getAttribute(CoreAttributes.FILENAME.key());
        if (filename != null && filename.toLowerCase().endsWith(".rar")) {
            filename = filename.substring(0, filename.length() - 4);
        }
        return filename;
    }
}
