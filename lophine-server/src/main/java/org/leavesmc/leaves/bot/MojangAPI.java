/*
 * This file is part of Leaves (https://github.com/LeavesMC/Leaves)
 *
 * Leaves is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Lesser General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * Leaves is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
 * GNU Lesser General Public License for more details.
 *
 * You should have received a copy of the GNU Lesser General Public License
 * along with Leaves. If not, see <https://www.gnu.org/licenses/>.
 */

package org.leavesmc.leaves.bot;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.*;

public final class MojangAPI {

    private static final Map<String, CacheEntry> CACHE = new ConcurrentHashMap<>();
    private static final Map<String, CompletableFuture<String[]>> IN_FLIGHT = new ConcurrentHashMap<>();

    private static final long CACHE_TTL = TimeUnit.HOURS.toMillis(6);
    private static final long NEGATIVE_TTL = TimeUnit.MINUTES.toMillis(10);
    private static final int TIMEOUT_MS = 5000;

    private static final ExecutorService EXECUTOR =
            Executors.newFixedThreadPool(Math.max(2, Runtime.getRuntime().availableProcessors()));

    private MojangAPI() {}

    public static CompletableFuture<String[]> getSkinAsync(String name) {
        if (name == null || name.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }

        CacheEntry cached = CACHE.get(name);
        if (cached != null && !cached.isExpired()) {
            return CompletableFuture.completedFuture(cached.value);
        }

        return IN_FLIGHT.computeIfAbsent(name, n ->
                CompletableFuture.supplyAsync(() -> fetchSkinInternal(n), EXECUTOR)
                        .whenComplete((r, t) -> IN_FLIGHT.remove(n))
        );
    }

    private static String[] fetchSkinInternal(String name) {
        try {
            CacheEntry cached = CACHE.get(name);
            if (cached != null && cached.failed && !cached.isExpired()) {
                return null;
            }

            String uuid = fetchUUID(name);
            if (uuid == null) {
                cacheFail(name);
                return null;
            }

            String[] skin = fetchSkin(uuid);
            if (skin == null) {
                cacheFail(name);
                return null;
            }

            CACHE.put(name, CacheEntry.success(skin));
            return skin;
        } catch (Exception e) {
            cacheFail(name);
            return null;
        }
    }

    private static void cacheFail(String name) {
        CACHE.put(name, CacheEntry.fail());
    }

    private static String fetchUUID(String name) throws Exception {
        JsonObject obj = getJson(
                "https://api.mojang.com/users/profiles/minecraft/" + name
        );
        return obj != null && obj.has("id") ? obj.get("id").getAsString() : null;
    }

    private static String[] fetchSkin(String uuid) throws Exception {
        JsonObject obj = getJson(
                "https://sessionserver.mojang.com/session/minecraft/profile/"
                        + uuid + "?unsigned=false"
        );
        if (obj == null) return null;

        JsonArray props = obj.getAsJsonArray("properties");
        if (props == null || props.isEmpty()) return null;

        JsonObject p = props.get(0).getAsJsonObject();
        return new String[]{
                p.get("value").getAsString(),
                p.get("signature").getAsString()
        };
    }

    private static JsonObject getJson(String url) throws Exception {
        HttpURLConnection conn = (HttpURLConnection) URI.create(url).toURL().openConnection();
        conn.setConnectTimeout(TIMEOUT_MS);
        conn.setReadTimeout(TIMEOUT_MS);
        conn.setUseCaches(false);

        if (conn.getResponseCode() != 200) {
            return null;
        }

        try (InputStreamReader reader = new InputStreamReader(
                conn.getInputStream(), StandardCharsets.UTF_8)) {
            return JsonParser.parseReader(reader).getAsJsonObject();
        }
    }

    private static final class CacheEntry {
        final String[] value;
        final long expireAt;
        final boolean failed;

        private CacheEntry(String[] value, long ttl, boolean failed) {
            this.value = value;
            this.expireAt = System.currentTimeMillis() + ttl;
            this.failed = failed;
        }

        static CacheEntry success(String[] value) {
            return new CacheEntry(value, CACHE_TTL, false);
        }

        static CacheEntry fail() {
            return new CacheEntry(null, NEGATIVE_TTL, true);
        }

        boolean isExpired() {
            return System.currentTimeMillis() > expireAt;
        }
    }
}