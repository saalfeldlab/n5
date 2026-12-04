package org.janelia.saalfeldlab.n5;

import com.google.gson.JsonIOException;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Reader;
import java.io.Writer;
import java.lang.reflect.Array;
import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import org.janelia.saalfeldlab.n5.N5Exception.N5IOException;
import org.janelia.saalfeldlab.n5.N5Exception.N5JsonParseException;
import org.janelia.saalfeldlab.n5.readdata.ReadData;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;
import com.google.gson.JsonPrimitive;
import com.google.gson.JsonSyntaxException;
import com.google.gson.reflect.TypeToken;


/**
 * Utility class for working with JSON.
 *
 * @author Stephan Saalfeld
 */
public interface GsonUtils {

	/**
	 * Reads the attributes json from a given {@link Reader}.
	 * <p>
	 * Any json value is returned as is, so this may be a non-object,
	 * including {@link com.google.gson.JsonNull} for the json literal
	 * {@code null}. Requiring a {@link JsonObject} is up to the caller (see
	 * {@link #asJsonObject}).
	 *
	 * @param reader
	 *            the reader
	 * @param gson
	 * 			  to parse Json from the {@code reader}
	 * @return the root json element of the attributes, or {@code null} if the
	 * 			  document is empty (or whitespace-only)
	 * @throws JsonSyntaxException
	 * 			  if the json cannot be parsed
	 * @throws JsonIOException
	 * 			  if reading from {@code reader} fails
	 */
	static JsonElement readAttributes(final Reader reader, final Gson gson) {

		return gson.fromJson(reader, JsonElement.class);
	}

	/**
	 * Reads the attributes json from a given {@link ReadData}.
	 * <p>
	 * Any json value is returned as is, so this may be a non-object,
	 * including {@link com.google.gson.JsonNull} for the json literal
	 * {@code null}. Requiring a {@link JsonObject} is up to the caller (see
	 * {@link #asJsonObject}).
	 *
	 * @param readData
	 *            the JSON
	 * @param gson
	 * 			  to parse Json from the {@code readData}
	 * @return the root json element of the attributes, or {@code null} if the
	 * 			  document is empty (or whitespace-only)
	 * @throws JsonSyntaxException
	 * 			  if the json cannot be parsed
	 * @throws JsonIOException
	 * 			  if reading from {@code readData} fails
	 * @throws N5IOException
	 * 			  if {@code readData} cannot be materialized
	 */
	static JsonElement readAttributes(final ReadData readData, final Gson gson) {

		return fromJson(gson, readData, JsonElement.class);
	}

	static <T> T readAttribute(
			final JsonElement root,
			final String normalizedAttributePath,
			final Class<T> cls,
			final Gson gson) throws JsonSyntaxException, NumberFormatException, ClassCastException {

		return readAttribute(root, normalizedAttributePath, TypeToken.get(cls).getType(), gson);
	}

	static <T> T readAttribute(
			final JsonElement root,
			final String normalizedAttributePath,
			final Type type,
			final Gson gson) throws JsonSyntaxException, NumberFormatException, ClassCastException {

		final JsonElement attribute = getAttribute(root, normalizedAttributePath);
		return parseAttributeElement(attribute, gson, type);
	}

	/**
	 * Deserialize the {@code attribute} as {@link Type type} {@code T}.
	 *
	 * @param attribute
	 *            to deserialize as {@link Type type}
	 * @param gson
	 *            used to deserialize {@code attribute}
	 * @param type
	 *            to deserialize {@code attribute} as
	 * @param <T>
	 *            return type represented by {@link Type type}
	 * @return the deserialized attribute object, or {@code null} if
	 *         {@code attribute} is {@code null}. A json null is a valid value
	 *         of any {@code T}: it is returned as {@code JsonNull.INSTANCE} if
	 *         {@code type} is {@code JsonElement} or {@code JsonNull}, otherwise
	 *         as {@code null}.
	 * @throws ClassCastException
	 *         if {@code attribute} cannot be deserialized as {@code T}
	 */
	@SuppressWarnings("unchecked")
	static <T> T parseAttributeElement(final JsonElement attribute, final Gson gson, final Type type) throws JsonSyntaxException, NumberFormatException, ClassCastException {

		if (attribute == null)
			return null;

		if (attribute.isJsonNull())
			return (type == JsonElement.class || type == JsonNull.class) ? (T) JsonNull.INSTANCE : null;

		final Class<?> clazz = (type instanceof Class<?>) ? ((Class<?>)type) : null;
		if (clazz != null && clazz.isAssignableFrom(HashMap.class)) {
			final Type mapType = new TypeToken<Map<String, Object>>() {

			}.getType();
			final Map<String, Object> retMap = gson.fromJson(attribute, mapType);
			// noinspection unchecked
			return (T)retMap;
		}
		if (attribute instanceof JsonArray) {
			final JsonArray array = attribute.getAsJsonArray();
			try {
				final T retArray = GsonUtils.getJsonAsArray(gson, array, type);
				if (retArray != null)
					return retArray;
			} catch (final JsonSyntaxException e) {
				if (type == String.class)
					//noinspection unchecked
					return (T)gson.toJson(attribute);
			}
		}
		try {
			final T parsedResult = gson.fromJson(attribute, type);
			if (parsedResult == null)
				throw new ClassCastException("Cannot parse json as type " + type.getTypeName());
			return parsedResult;
		} catch (final JsonSyntaxException e) {
			if (type == String.class)
				//noinspection unchecked
				return (T)gson.toJson(attribute);
			throw e;
		}
	}

	/**
	 * Return the attribute at {@code normalizedAttributePath} as a
	 * {@link JsonElement}. Does not attempt to parse the attribute.
	 * to search for the {@link JsonElement} at location
	 * {@code normalizedAttributePath}
	 *
	 * @param root
	 * 			containing an attribute at normalizedAttributePath
	 * @param normalizedAttributePath
	 *            to the attribute
	 * @return the attribute as a {@link JsonElement}.
	 */
	static JsonElement getAttribute(JsonElement root, final String normalizedAttributePath) {

		final String[] pathParts = normalizedAttributePath.split("(?<!\\\\)/");
		for (int i = 0; i < pathParts.length; i++) {
			final String pathPart = pathParts[i];
			if (pathPart.isEmpty())
				continue;
			final String pathPartWithoutEscapeCharacters = pathPart
					.replaceAll("\\\\/", "/")
					.replaceAll("\\\\\\[", "[");
			if (root instanceof JsonObject && root.getAsJsonObject().get(pathPartWithoutEscapeCharacters) != null) {
				final JsonObject jsonObject = root.getAsJsonObject();
				root = jsonObject.get(pathPartWithoutEscapeCharacters);
			} else {
				final Matcher matcher = N5URI.ARRAY_INDEX.matcher(pathPart);
				if (root != null && root.isJsonArray() && matcher.matches()) {
					final int index = Integer.parseInt(matcher.group().replace("[", "").replace("]", ""));
					final JsonArray jsonArray = root.getAsJsonArray();
					if (index >= jsonArray.size()) {
						return null;
					}
					root = jsonArray.get(index);
				} else {
					return null;
				}
			}
		}
		return root;
	}

	/**
	 * Best effort implementation of {@link N5Reader#listAttributes(String)}
	 * with limited type resolution. Maps each top-level member of
	 * {@code root} to a class inferred from its json value:
	 * <ul>
	 * <li>{@code null} for a json {@code null}</li>
	 * <li>{@code boolean.class} for {@code true} or {@code false}</li>
	 * <li>{@code long.class} for an integral number (including, e.g.,
	 * {@code 1.0})</li>
	 * <li>{@code double.class} for any other number</li>
	 * <li>{@code String.class} for a string</li>
	 * <li>{@code Object.class} for an object</li>
	 * <li>{@code boolean[].class}, {@code long[].class},
	 * {@code double[].class}, or {@code String[].class} for a non-empty array
	 * whose elements are all of that kind (an array that mixes integral and
	 * other numbers is {@code double[].class})</li>
	 * <li>{@code Object[].class} for any other array, including an empty
	 * one</li>
	 * </ul>
	 *
	 * @param root
	 *            the json element
	 * @return the attribute map (empty if {@code root} is {@code null})
	 * @throws N5JsonParseException
	 *            if {@code root} is not {@code null} and not a json object
	 */
	static Map<String, Class<?>> listAttributes(final JsonElement root) throws N5JsonParseException {

		if (root == null) {
			return new HashMap<>();
		}
		if (!root.isJsonObject()) {
			throw new N5JsonParseException("JsonElement found, but was not JsonObject");
		}

		final HashMap<String, Class<?>> attributes = new HashMap<>();
		root.getAsJsonObject().entrySet().forEach(entry -> {
			final Class<?> clazz;
			final String key = entry.getKey();
			final JsonElement jsonElement = entry.getValue();
			if (jsonElement.isJsonNull())
				clazz = null;
			else if (jsonElement.isJsonPrimitive())
				clazz = classForJsonPrimitive((JsonPrimitive)jsonElement);
			else if (jsonElement.isJsonArray()) {
				final JsonArray jsonArray = (JsonArray)jsonElement;
				Class<?> arrayElementClass = Object.class;
				if (jsonArray.size() > 0) {
					final JsonElement firstElement = jsonArray.get(0);
					if (firstElement.isJsonPrimitive()) {
						arrayElementClass = classForJsonPrimitive(firstElement.getAsJsonPrimitive());
						for (int i = 1; i < jsonArray.size() && arrayElementClass != Object.class; ++i) {
							final JsonElement element = jsonArray.get(i);
							if (element.isJsonPrimitive()) {
								final Class<?> nextArrayElementClass = classForJsonPrimitive(
										element.getAsJsonPrimitive());
								if (nextArrayElementClass != arrayElementClass)
									if (nextArrayElementClass == double.class && arrayElementClass == long.class)
										arrayElementClass = double.class;
									else {
										arrayElementClass = Object.class;
										break;
									}
							} else {
								arrayElementClass = Object.class;
								break;
							}
						}
					}
					clazz = Array.newInstance(arrayElementClass, 0).getClass();
				} else
					clazz = Object[].class;
			} else
				clazz = Object.class;
			attributes.put(key, clazz);
		});
		return attributes;
	}

	static <T> T getJsonAsArray(final Gson gson, final JsonArray array, final Class<T> cls) {

		return getJsonAsArray(gson, array, TypeToken.get(cls).getType());
	}

	@SuppressWarnings("unchecked")
	static <T> T getJsonAsArray(final Gson gson, final JsonArray array, final Type type) {

		final Class<?> clazz = (type instanceof Class<?>) ? ((Class<?>)type) : null;

		if (type == boolean[].class) {
			final boolean[] retArray = new boolean[array.size()];
			for (int i = 0; i < array.size(); i++) {
				final Boolean value = gson.fromJson(array.get(i), boolean.class);
				retArray[i] = value;
			}
			return (T)retArray;
		} else if (type == double[].class) {
			final double[] retArray = new double[array.size()];
			for (int i = 0; i < array.size(); i++) {
				final double value = gson.fromJson(array.get(i), double.class);
				retArray[i] = value;
			}
			return (T)retArray;
		} else if (type == float[].class) {
			final float[] retArray = new float[array.size()];
			for (int i = 0; i < array.size(); i++) {
				final float value = gson.fromJson(array.get(i), float.class);
				retArray[i] = value;
			}
			return (T)retArray;
		} else if (type == long[].class) {
			final long[] retArray = new long[array.size()];
			for (int i = 0; i < array.size(); i++) {
				final long value = gson.fromJson(array.get(i), long.class);
				retArray[i] = value;
			}
			return (T)retArray;
		} else if (type == short[].class) {
			final short[] retArray = new short[array.size()];
			for (int i = 0; i < array.size(); i++) {
				final short value = gson.fromJson(array.get(i), short.class);
				retArray[i] = value;
			}
			return (T)retArray;
		} else if (type == int[].class) {
			final int[] retArray = new int[array.size()];
			for (int i = 0; i < array.size(); i++) {
				final int value = gson.fromJson(array.get(i), int.class);
				retArray[i] = value;
			}
			return (T)retArray;
		} else if (type == byte[].class) {
			final byte[] retArray = new byte[array.size()];
			for (int i = 0; i < array.size(); i++) {
				final byte value = gson.fromJson(array.get(i), byte.class);
				retArray[i] = value;
			}
			return (T)retArray;
		} else if (type == char[].class) {
			final char[] retArray = new char[array.size()];
			for (int i = 0; i < array.size(); i++) {
				final char value = gson.fromJson(array.get(i), char.class);
				retArray[i] = value;
			}
			return (T)retArray;
		} else if (clazz != null && clazz.isArray()) {
			final Class<?> componentCls = clazz.getComponentType();
			final Object[] clsArray = (Object[])Array.newInstance(componentCls, array.size());
			for (int i = 0; i < array.size(); i++) {
				clsArray[i] = gson.fromJson(array.get(i), componentCls);
			}
			// noinspection unchecked
			return (T)clsArray;
		}
		return null;
	}

	/**
	 * Return a reasonable class for a {@link JsonPrimitive}. Possible return
	 * types are
	 * <ul>
	 * <li>boolean</li>
	 * <li>double</li>
	 * <li>String</li>
	 * <li>Object</li>
	 * </ul>
	 *
	 * @param jsonPrimitive
	 *            the json primitive
	 * @return the class
	 */
	static Class<?> classForJsonPrimitive(final JsonPrimitive jsonPrimitive) {

		if (jsonPrimitive.isBoolean())
			return boolean.class;
		else if (jsonPrimitive.isNumber()) {
			final Number number = jsonPrimitive.getAsNumber();
			if (number.longValue() == number.doubleValue())
				return long.class;
			else
				return double.class;
		} else if (jsonPrimitive.isString())
			return String.class;
		else
			return Object.class;
	}

	/**
	 * If there is an attribute in {@code root} such that it can be parsed and
	 * deserialized as {@code T},
	 * then remove it from {@code root}, write {@code root} to the
	 * {@code writer}, and return the removed attribute.
	 * <p>
	 * If there is an attribute at the location specified by
	 * {@code normalizedAttributePath} but it cannot be deserialized to
	 * {@code T}, then it is not removed.
	 * <p>
	 * If nothing is removed, then {@code root} is not written to the
	 * {@code writer}.
	 * to write the modified {@code root} to after removal of the attribute to
	 * remove the attribute from
	 *
	 *
	 * @param <T> the type of the attribute to be removed
	 * @param writer to write the modified JsonElement, which no longer contains the removed attribute
	 * @param root element to remove the attribute from
	 * @param normalizedAttributePath
	 *            to the attribute location of the attribute to remove to
	 *            deserialize the attribute with of the removed attribute
	 * @param cls of the type of the attribute to be removed
	 * @param gson used to deserialize the JsonElement as {@code T}
	 * @return the removed attribute, or null if nothing removed
	 * @throws IOException
	 *             if unable to write to the {@code writer}
	 */
	static <T> T removeAttribute(
			final Writer writer,
			final JsonElement root,
			final String normalizedAttributePath,
			final Class<T> cls,
			final Gson gson) throws JsonSyntaxException, NumberFormatException, ClassCastException, IOException  {

		final T removed = removeAttribute(root, normalizedAttributePath, cls, gson);
		if (removed != null) {
			writeAttributes(writer, root, gson);
		}
		return removed;
	}

	/**
	 * If there is an attribute in {@code root} at location
	 * {@code normalizedAttributePath} then remove it from {@code root}..
	 * to write the modified {@code root} to after removal of the attribute to
	 * remove the attribute from
	 *
	 * @param writer to write the modified JsonElement, which no longer contains the removed attribute
	 * @param root to remove the attribute from
	 * @param normalizedAttributePath
	 *            to the attribute location to deserialize the attribute with
	 * @param gson to write the attribute to the  {@code writer}
	 * @return if the attribute was removed or not
	 * @throws IOException if an error occurs while writing to the {@code writer}
	 */
	static boolean removeAttribute(
			final Writer writer,
			final JsonElement root,
			final String normalizedAttributePath,
			final Gson gson) throws JsonSyntaxException, NumberFormatException, ClassCastException, IOException  {

		final JsonElement removed = removeAttribute(root, normalizedAttributePath, JsonElement.class, gson);
		if (removed != null) {
			writeAttributes(writer, root, gson);
			return true;
		}
		return false;
	}

	/**
	 * If there is an attribute in {@code root} such that it can be parsed and
	 * desrialized as {@code T},
	 * then remove it from {@code root} and return the removed attribute.
	 * <p>
	 * If there is an attribute at the location specified by
	 * {@code normalizedAttributePath} but it cannot be deserialized to
	 * {@code T}, then it is not removed.
	 * to remove the attribute from
	 *
	 * @param <T> the type of the attribute to be removed
	 * @param root element to remove the attribute from
	 * @param normalizedAttributePath
	 *            to the attribute location of the attribute to remove to
	 *            deserialize the attribute with of the removed attribute
	 * @param cls of the type of the attribute to be removed
	 * @param gson used to deserialize the JsonElement as {@code T}
	 * @return the removed attribute, or null if nothing removed
	 * @throws JsonSyntaxException if the attribute is not valid json
	 * @throws NumberFormatException if {@code T} is a {@link Number} but the attribute cannot be parsed as {@code T}
	 * @throws ClassCastException if an attribute exists at this path, but is not of type {@code T}
	 */
	static <T> T removeAttribute(
			final JsonElement root,
			final String normalizedAttributePath,
			final Class<T> cls,
			final Gson gson) throws JsonSyntaxException, NumberFormatException, ClassCastException {

		final T attribute = GsonUtils.readAttribute(root, normalizedAttributePath, cls, gson);
		if (attribute != null) {
			removeAttribute(root, normalizedAttributePath);
		}
		return attribute;
	}

	/**
	 * Remove and return the attribute at {@code normalizedAttributePath} as a
	 * {@link JsonElement}. Does not attempt to parse the attribute. to search
	 * for the {@link JsonElement} at location {@code normalizedAttributePath}
	 *
	 * @param root
	 *            the root JsonElement
	 * @param normalizedAttributePath
	 *            to the attribute
	 * @return the attribute as a {@link JsonElement}.
	 */
	static JsonElement removeAttribute(JsonElement root, final String normalizedAttributePath) {

		final String[] pathParts = normalizedAttributePath.split("(?<!\\\\)/");
		for (int i = 0; i < pathParts.length; i++) {
			final String pathPart = pathParts[i];
			if (pathPart.isEmpty())
				continue;
			final String pathPartWithoutEscapeCharacters = pathPart
					.replaceAll("\\\\/", "/")
					.replaceAll("\\\\\\[", "[");
			if (root instanceof JsonObject && root.getAsJsonObject().get(pathPartWithoutEscapeCharacters) != null) {
				final JsonObject jsonObject = root.getAsJsonObject();
				root = jsonObject.get(pathPartWithoutEscapeCharacters);
				if (i == pathParts.length - 1) {
					jsonObject.remove(pathPartWithoutEscapeCharacters);
				}
			} else {
				final Matcher matcher = N5URI.ARRAY_INDEX.matcher(pathPart);
				if (root != null && root.isJsonArray() && matcher.matches()) {
					final int index = Integer.parseInt(matcher.group().replace("[", "").replace("]", ""));
					final JsonArray jsonArray = root.getAsJsonArray();
					if (index >= jsonArray.size()) {
						return null;
					}
					root = jsonArray.get(index);
					if (i == pathParts.length - 1) {
						jsonArray.remove(index);
					}
				} else {
					return null;
				}
			}
		}
		return root;
	}

	/**
	 * Inserts {@code attribute} into {@code root} at location
	 * {@code normalizedAttributePath} and write the resulting {@code root}.
	 * <p>
	 * If {@code root} is not a {@link JsonObject}, then it is overwritten with
	 * an object containing {@code "normalizedAttributePath": attribute }
	 *
	 * @param writer
	 *            the writer
	 * @param root
	 *            the root json element
	 * @param normalizedAttributePath
	 *            the attribute path
	 * @param attribute
	 *            the attribute
	 * @param gson
	 *            the gson
	 * @param <T>
	 *            the attribute type
	 * @throws IOException
	 *             the exception
	 */
	static <T> void writeAttribute(
			final Writer writer,
			JsonElement root,
			final String normalizedAttributePath,
			final T attribute,
			final Gson gson) throws IOException {

		root = insertAttribute(root, normalizedAttributePath, attribute, gson);
		writeAttributes(writer, root, gson);
	}

	/**
	 * Writes the attributes JsonElement to a given {@link Writer}.
	 * This will overwrite any existing attributes.
	 *
	 * @param writer
	 *            the writer
	 * @param root
	 *            the root json element
	 * @param gson
	 *            the gson
	 * @throws IOException
	 *             the exception
	 */
	static void writeAttributes(
			final Writer writer,
			final JsonElement root,
			final Gson gson) throws IOException {

		gson.toJson(root, writer);
		writer.flush();
	}

	/**
	 * Lazily writes the attributes JsonElement into a new {@code ReadData}.
	 *
	 * @param root
	 * 		the root json element
	 * @param gson
	 * 		the gson
	 *
	 * @return a ReadData that will contain the serialized JsonElement when materialized.
	 */
	static ReadData writeAttributes(
			final JsonElement root,
			final Gson gson) {

		return ReadData.from(os -> {
			final OutputStreamWriter writer = new OutputStreamWriter(os, StandardCharsets.UTF_8);
			GsonUtils.writeAttributes(writer, root, gson);
		});
	}

	/**
	 * Deserialize the JSON contained in the specified readData into an object of the specified type.
	 *
	 * @param gson
	 * 		the {@code Gson} instance to use for de-serialization
	 * @param readData
	 * 		the readData containing the JSON from which the object is to be deserialized
	 * @param classOfT
	 * 		the class of T
	 * @param <T>
	 * 		the type of the desired object
	 *
	 * @return an object of type T from the Reader. Returns {@code null} if {@code json} is at EOF.
	 *
	 * @throws JsonSyntaxException
	 * 		if json is not a valid representation for an object of type typeOfT
	 * @throws IllegalStateException
	 * 		if no reader can be opened on readData
	 * @throws N5IOException
	 * 		N5IOException if there was a problem reading from readData
	 */
	static <T> T fromJson(
			final Gson gson,
			final ReadData readData,
			final Class<T> classOfT) throws JsonSyntaxException, IllegalStateException, N5IOException {
		return gson.fromJson(new InputStreamReader(readData.inputStream(), StandardCharsets.UTF_8), classOfT);
	}

	static JsonElement insertAttributes(JsonElement root, final Map<String, ?> attributes, final Gson gson) {

		for (final Map.Entry<String, ?> attribute : attributes.entrySet()) {
			root = insertAttribute(root, N5URI.normalizeAttributePath(attribute.getKey()), attribute.getValue(), gson);
		}
		return root;
	}

	static <T> JsonElement insertAttribute(
			JsonElement root,
			final String normalizedAttributePath,
			final T attribute,
			final Gson gson) {

		LinkedAttributePathToken<?> pathToken = N5URI.getAttributePathTokens(normalizedAttributePath);

		/* No path to traverse or build; just return the value */
		if (pathToken == null)
			return gson.toJsonTree(attribute);

		JsonElement json = root;
		while (pathToken != null) {

			final JsonElement parent = pathToken.setAndCreateParentElement(json);

			/*
			 * We may need to create or override the existing root if it is
			 * non-existent or incompatible.
			 */
			final boolean rootOverriden = json == root && parent != json;
			if (root == null || rootOverriden) {
				root = parent;
			}

			json = pathToken.writeChild(gson, attribute);

			pathToken = pathToken.next();
		}
		return root;
	}

	/**
	 * Helper that returns {@code json} as a {@link JsonObject}, or throws if
	 * it isn't one.
	 * <p>
	 * {@code null} is passed through.
	 * If {@code json} is a {@code JsonObject} it is returned as one.
	 * Anything else (an array, a primitive, or {@code JsonNull}) throws.
	 *
	 * @param json
	 * 		the json element, may be {@code null}
	 * @param context
	 * 		describes where {@code json} comes from, for the exception message
	 * 		(e.g., the attributes file). It is only called if {@code json} is
	 * 		rejected. May be {@code null}.
	 *
	 * @return {@code json} as a {@code JsonObject}, or {@code null} if {@code
	 * 		json} is {@code null}
	 *
	 * @throws N5JsonParseException
	 * 		if {@code json} is neither {@code null} nor a json object.
	 */
	static JsonObject asJsonObject(
			final JsonElement json,
			final Supplier<String> context) throws N5JsonParseException {

		if (json == null)
			return null;
		if (!json.isJsonObject()) {
			throw new N5JsonParseException(String.format("Expected JSON object%s, got %s",
					context == null ? "" : " in " + context.get(),
					json.isJsonNull() ? "null" : json.isJsonArray() ? "an array" : "a primitive"));
		}
		return json.getAsJsonObject();
	}
}
