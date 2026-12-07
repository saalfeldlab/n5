package org.janelia.saalfeldlab.n5;

import com.google.gson.Gson;
import com.google.gson.JsonElement;
import com.google.gson.JsonIOException;
import com.google.gson.JsonParseException;
import java.io.UncheckedIOException;
import org.janelia.saalfeldlab.n5.N5Exception.N5IOException;
import org.janelia.saalfeldlab.n5.N5Exception.N5JsonParseException;
import org.janelia.saalfeldlab.n5.N5Exception.N5NoSuchKeyException;
import org.janelia.saalfeldlab.n5.N5Path.N5DirectoryPath;
import org.janelia.saalfeldlab.n5.N5Path.N5FilePath;
import org.janelia.saalfeldlab.n5.readdata.ReadData;
import org.janelia.saalfeldlab.n5.readdata.VolatileReadData;

/**
 * Implements {@link HierarchyStore} operations on a {@link KeyValueRoot}.
 */
public class KeyValueRootHierarchyStore implements HierarchyStore {

	private final KeyValueRoot kvr;

	public KeyValueRootHierarchyStore(final KeyValueRoot kvr) {

		this.kvr = kvr;
	}

	@Override
	public JsonElement readAttributesJson(
			final N5DirectoryPath parent,
			final String filename,
			final Gson gson) throws N5IOException {

		final N5FilePath attributesPath = parent.resolve(filename).asFile();
		final JsonElement json;
		try (final VolatileReadData readData = kvr.createReadData(attributesPath);) {
			json = GsonUtils.readAttributes(readData, gson);
		} catch (final N5NoSuchKeyException e) {
			return null;
		} catch (final UncheckedIOException | N5IOException | JsonIOException e) {
			// NB: JsonIOException (a JsonParseException) is how Gson reports an
			// IOException of the underlying reader, so it is an IO error, not a
			// parse error.
			throw new N5IOException("Failed to read attributes from " + attributesPath, e);
		} catch (final JsonParseException e) {
			throw new N5JsonParseException("Failed to parse attributes from " + attributesPath, e);
		}
		// NB: Gson parses an empty (or whitespace-only) document to null. That
		// cannot be parsed as json, and must not be confused with a missing file.
		if (json == null)
			throw new N5JsonParseException("Empty attributes file " + attributesPath);
		return json;
	}

	@Override
	public boolean isDirectory(final N5DirectoryPath path) {

		return kvr.isDirectory(path);
	}

	@Override
	public String[] listDirectories(final N5DirectoryPath path) throws N5IOException, N5NoSuchKeyException {

		return kvr.listDirectories(path);
	}

	@Override
	public void writeAttributesJson(
			final N5DirectoryPath parent,
			final String filename,
			final JsonElement attributes,
			final Gson gson) throws N5IOException {

		final N5FilePath attributesPath = parent.resolve(filename).asFile();
		final ReadData attributesReadData = GsonUtils.writeAttributes(attributes, gson);
		try {
			kvr.write(attributesPath, attributesReadData);
		} catch (UncheckedIOException | N5IOException e) {
			throw new N5IOException("Failed to write attributes to " + attributesPath, e);
		}
	}

	@Override
	public void removeAttributesJson(
			final N5DirectoryPath parent,
			final String filename) throws N5IOException {

		kvr.delete(parent.resolve(filename).asFile());
	}

	@Override
	public void removeDirectory(final N5DirectoryPath path) throws N5IOException {

		kvr.delete(path);
	}

	@Override
	public void createDirectories(N5DirectoryPath path) throws N5IOException {

		kvr.createDirectories(path);
	}
}
