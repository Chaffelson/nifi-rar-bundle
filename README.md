# NiFi RAR Bundle

A custom Apache NiFi processor bundle for unpacking RAR archives, including RAR5.

## Overview

This bundle provides the **UnpackRar** processor which extracts files from RAR archives and emits each contained file as a separate FlowFile. It uses [sevenzipjbinding](https://github.com/borisbrodski/sevenzipjbinding) for extraction.

## Building

Requires Java 21 and Maven.

```bash
cd nifi-rar-bundle
mvn clean package
```

The NAR file will be created at: `nifi-rar-nar/target/nifi-rar-nar-1.0.0.nar`

## Installation

Copy the NAR file to your NiFi `lib` directory and restart NiFi:

```bash
cp nifi-rar-nar/target/nifi-rar-nar-1.0.0.nar $NIFI_HOME/lib/
```

Or upload it via the NiFi UI: Controller Settings → Local Extensions → Upload NAR.

## Usage

1. Add the **UnpackRar** processor to your flow
2. Connect input (RAR files) to the processor
3. Route the `success` relationship to downstream processors for extracted files
4. Route the `original` relationship to handle the source archive after extraction
5. Route the `failure` relationship to handle extraction errors

### Properties

| Property | Default | Description |
|----------|---------|-------------|
| Max Memory Size | 64 MB | Archives smaller than this are processed in memory; larger ones use a temp file |

### Relationships

| Relationship | Description |
|--------------|-------------|
| success | Extracted files from the archive |
| original | The original RAR archive after successful extraction |
| failure | The original RAR archive if extraction fails |

### Output Attributes

Each extracted FlowFile includes:

| Attribute | Description |
|-----------|-------------|
| filename | Name of the extracted file |
| path | Path within the archive |
| fragment.identifier | UUID linking all files from the same archive |
| fragment.index | Index of this file (1-based) |
| fragment.count | Total number of files extracted |
| segment.original.filename | Name of the source RAR file |
| file.size | Uncompressed size |
| file.lastModifiedTime | Last modified timestamp |

## Testing

The repository includes a test RAR5 archive. Run tests with:

```bash
mvn test
```

Tests will skip on unsupported platforms (e.g., macOS ARM64).

## Platform Support

The sevenzipjbinding library includes native binaries for:

| Platform | Architectures |
|----------|---------------|
| Linux | amd64, i386, arm64 |
| macOS | x86_64 (Intel only) |
| Windows | amd64, x86 |

**Note:** macOS ARM64 (Apple Silicon) is not supported by sevenzipjbinding. The NAR works correctly on Linux x86_64/amd64, which is typical for Kubernetes/container environments.

## License

This processor is provided under the Apache License 2.0.

This bundle includes sevenzipjbinding which is LGPL licensed. The LGPL allows linking/bundling for use in proprietary or differently-licensed applications.

## Limitations

- Designed for single-archive input (one RAR file per FlowFile)
- Does not support password-protected archives (can be added if needed)
- Large archives use temporary disk space during extraction
- No native support for macOS ARM64 (Apple Silicon)
