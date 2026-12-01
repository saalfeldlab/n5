package org.janelia.saalfeldlab.n5.codec;

import java.util.Arrays;
import java.util.Objects;

import org.janelia.saalfeldlab.n5.DataType;
import org.janelia.saalfeldlab.n5.DatasetAttributes;

/**
 * Pads chunks cropped at the dataset border to the full chunk size with a fill
 * value. See {@link PadCodec}.
 * <p>
 * The fill value is given as the bytes of one element in a byte order, as
 * produced by the format that parses it (e.g. n5-zarr's
 * {@code createFillBytes}). This class does not parse fill values. Without
 * fill bytes, chunks are padded with zeros.
 * <p>
 * Put it first among a dataset's codecs: padding after a codec that changes
 * the block shape (e.g. reshape, transpose) would put the fill in the wrong
 * place. It is not registered with
 * {@link org.janelia.saalfeldlab.n5.serialization.NameConfig NameConfig}, so it
 * can't be serialized into a format's metadata.
 * <p>
 * n5-zarr does not use it as a codec: Zarr datasets pad edge chunks before
 * they reach the codecs, using {@link PadCodec} directly.
 */
public class PadCodecInfo implements DatasetCodecInfo {

	private static final long serialVersionUID = -1452893458238715095L;

	public static final String TYPE = "n5-pad";

	// one element of the fill value, or null for zero
	private final byte[] fillBytes;

	// the boxed fill value, or null to use fillBytes
	private final Object fillValue;

	/**
	 * Pads with zeros ({@code ""} for {@link DataType#STRING}).
	 */
	public PadCodecInfo() {

		this(null);
	}

	/**
	 * Pads with the value encoded in {@code fillBytes}.
	 *
	 * @param fillBytes
	 *            the bytes of one element of the fill value, or {@code null}
	 *            for zero. Missing trailing bytes are zero.
	 * @param byteOrder
	 *            the byte order of {@code fillBytes}
	 */
	public PadCodecInfo(final byte[] fillBytes) {

		this.fillBytes = fillBytes == null ? null : fillBytes.clone();
		this.fillValue = null;
	}

	/**
	 * Pads with {@code fillValue}. See
	 * {@link PadCodec#PadCodec(int[], DataType, Object)} for how it is
	 * converted to the blocks' data type. Since the data type is not known
	 * here, a value that does not fit it fails when the codec is created.
	 *
	 * @param fillValue
	 *            the fill value: a {@link Number} for numeric types, a
	 *            {@link String} for {@link DataType#STRING}, or {@code null}
	 *            for zero ({@code ""} for {@link DataType#STRING})
	 */
	public PadCodecInfo(final Object fillValue) {

		this.fillBytes = null;
		this.fillValue = fillValue;
	}

	@Override
	public String getType() {

		return TYPE;
	}

	/**
	 * @return the bytes of one element of the fill value (a copy), or
	 *         {@code null} for zero
	 */
	public byte[] getFillBytes() {

		return fillBytes == null ? null : fillBytes.clone();
	}

	/**
	 * @return the fill value given to {@link #PadCodecInfo(Object)}, or
	 *         {@code null} if this was created from fill bytes or pads with zero
	 */
	public Object getFillValue() {

		return fillValue;
	}

	@Override
	public DatasetCodec<?, ?> create(final DatasetAttributes attributes) {

		return create(attributes.getDataType(), attributes.getChunkSize());
	}

	@Override
	public DatasetCodec<?, ?> create(final DatasetAttributes attributes, final DataType sourceDataType) {

		return create(sourceDataType, attributes.getChunkSize());
	}

	@Override
	public DatasetCodec<?, ?> create(final DatasetAttributes attributes, final DataType sourceDataType,
			final SourceBlockSize sourceBlockSize) {

		return create(sourceDataType, sourceBlockSize.full());
	}

	private DatasetCodec<?, ?> create(final DataType dataType, final int[] chunkSize) {

		if (fillValue != null)
			return new PadCodec<>(chunkSize, dataType, fillValue);

		return new PadCodec<>(chunkSize, dataType, fillBytes);
	}

	@Override
	public boolean equals(final Object obj) {

		if (!(obj instanceof PadCodecInfo))
			return false;
		final PadCodecInfo other = (PadCodecInfo)obj;
		return Arrays.equals(fillBytes, other.fillBytes) && Objects.equals(fillValue, other.fillValue);
	}

	@Override
	public int hashCode() {

		return 31 * Arrays.hashCode(fillBytes) + Objects.hashCode(fillValue);
	}

	@Override
	public String toString() {

		final String fill = fillValue != null ? fillValue.toString()
				: fillBytes != null ? Arrays.toString(fillBytes) : "0";
		return "PadCodecInfo{fill=" + fill + "}";
	}
}
