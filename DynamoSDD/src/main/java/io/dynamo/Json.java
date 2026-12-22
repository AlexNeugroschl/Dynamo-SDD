package io.dynamo;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.io.IOException;

/** Single configured mapper; concurrent use is safe after construction. */
public final class Json {
    public static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private Json() { }
    public static byte[] bytes(Object value) throws IOException { return MAPPER.writeValueAsBytes(value); }
    public static <T> T read(byte[] bytes, Class<T> type) throws IOException { return MAPPER.readValue(bytes, type); }
    public static <T> T read(byte[] bytes, TypeReference<T> type) throws IOException { return MAPPER.readValue(bytes, type); }
    public static JsonNode tree(byte[] bytes) throws IOException { return MAPPER.readTree(bytes); }
}
