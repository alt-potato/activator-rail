package activatorrail.bridge;

import com.mojang.brigadier.ParseResults;
import com.mojang.brigadier.context.ParsedCommandNode;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import net.minecraft.advancements.DisplayInfo;
import net.minecraft.network.chat.Component;
import net.minecraft.resources.ResourceLocation;
import net.minecraft.server.MinecraftServer;
import net.minecraft.server.level.ServerPlayer;
import net.minecraft.world.entity.Entity;
import net.minecraft.world.level.GameRules;
import net.minecraft.world.scores.Team;
import net.minecraftforge.common.util.FakePlayer;
import net.minecraftforge.event.CommandEvent;
import net.minecraftforge.event.ServerChatEvent;
import net.minecraftforge.event.TickEvent;
import net.minecraftforge.event.TickEvent.ServerTickEvent;
import net.minecraftforge.event.entity.living.LivingDeathEvent;
import net.minecraftforge.event.entity.player.AdvancementEvent.AdvancementEarnEvent;
import net.minecraftforge.event.entity.player.PlayerEvent.PlayerLoggedInEvent;
import net.minecraftforge.event.entity.player.PlayerEvent.PlayerLoggedOutEvent;
import net.minecraftforge.event.server.ServerStartedEvent;
import net.minecraftforge.event.server.ServerStoppedEvent;
import net.minecraftforge.event.server.ServerStoppingEvent;
import net.minecraftforge.eventbus.api.EventPriority;
import net.minecraftforge.eventbus.api.SubscribeEvent;

/** Reports what happens in the game to the driver. */
public final class GameEvents {
    private static final int PLAYER_COUNT_INTERVAL_TICKS = 20;

    private static final ResourceLocation NOT_RESCUED_IN_TIME =
        new ResourceLocation("hardcorerevival", "not_rescued_in_time");

    private final Map<UUID, String> preventedDeaths = new HashMap<>();
    private final ActivatorRailBridge bridge;
    private final GameActions actions;

    GameEvents(ActivatorRailBridge bridge, GameActions actions) {
        this.bridge = bridge;
        this.actions = actions;
    }

    @SubscribeEvent
    public void onServerStarted(ServerStartedEvent event) {
        reportPlayers(event.getServer());
        bridge.markReady();
        bridge.send(Messages.ready());
    }

    /** Counts regularly, as a player who is leaving is still listed during the event. */
    @SubscribeEvent
    public void onServerTick(ServerTickEvent event) {
        if (event.phase == TickEvent.Phase.END
            && event.getServer().getTickCount() % PLAYER_COUNT_INTERVAL_TICKS == 0) {
            reportPlayers(event.getServer());
        }
    }

    private void reportPlayers(MinecraftServer server) {
        int online = (int) server.getPlayerList().getPlayers().stream().filter(GameEvents::isRealPlayer).count();
        bridge.reportPlayers(new PlayerCount(online, server.getPlayerList().getMaxPlayers()));
    }

    @SubscribeEvent
    public void onServerStopping(ServerStoppingEvent event) {
        actions.refuseRequests();
    }

    /**
     * Posted once the world is saved, also after a crash. If another mod's thread keeps the process alive after
     * this, the driver ends it only if the bridge is disconnected.
     */
    @SubscribeEvent
    public void onServerStopped(ServerStoppedEvent event) {
        actions.refuseRequests();
        bridge.close();
    }

    @SubscribeEvent(priority = EventPriority.LOWEST)
    public void onChat(ServerChatEvent event) {
        bridge.send(Messages.chat(event.getUsername(), event.getPlayer().getStringUUID(),
            event.getMessage().getString()));
    }

    @SubscribeEvent
    public void onJoin(PlayerLoggedInEvent event) {
        if (isRealPlayer(event.getEntity())) {
            bridge.send(Messages.join(event.getEntity().getGameProfile().getName()));
        }
    }

    @SubscribeEvent
    public void onLeave(PlayerLoggedOutEvent event) {
        if (isRealPlayer(event.getEntity())) {
            bridge.send(Messages.leave(event.getEntity().getGameProfile().getName()));
        }
    }

    /**
     * Hardcore Revival cancels a player's death and knocks the player out instead. If nobody comes to the rescue,
     * the player then dies of that alone, so what caused the knockout is reported in its place.
     */
    @SubscribeEvent(priority = EventPriority.LOWEST, receiveCanceled = true)
    public void onDeath(LivingDeathEvent event) {
        if (!isRealPlayer(event.getEntity())) {
            return;
        }
        UUID player = event.getEntity().getUUID();
        String text = event.getEntity().getCombatTracker().getDeathMessage().getString();
        if (event.isCanceled()) {
            preventedDeaths.put(player, text);
            return;
        }
        String cause = preventedDeaths.remove(player);
        if (cause != null && event.getSource().typeHolder().is(NOT_RESCUED_IN_TIME)) {
            text = cause;
        }
        if (isAnnouncedToEveryone(event.getEntity())) {
            bridge.send(Messages.death(text));
        }
    }

    @SubscribeEvent
    public void onAdvancement(AdvancementEarnEvent event) {
        DisplayInfo display = event.getAdvancement().getDisplay();
        if (isRealPlayer(event.getEntity()) && display != null && display.shouldAnnounceChat()
            && event.getEntity().level().getGameRules().getBoolean(GameRules.RULE_ANNOUNCE_ADVANCEMENTS)) {
            Component text = Component.translatable("chat.type.advancement." + display.getFrame().getName(),
                event.getEntity().getDisplayName(), event.getAdvancement().getChatComponent());
            bridge.send(Messages.advancement(text.getString()));
        }
    }

    @SubscribeEvent(priority = EventPriority.LOWEST)
    public void onCommand(CommandEvent event) {
        if (isPermittedStop(event.getParseResults())) {
            bridge.markStopping();
            bridge.send(Messages.stopRequested());
        }
    }

    /** Parsing skips commands that the source may not run, and leaves unexpected input unread. */
    static boolean isPermittedStop(ParseResults<?> command) {
        List<? extends ParsedCommandNode<?>> nodes = command.getContext().getNodes();
        return !nodes.isEmpty() && nodes.get(0).getNode().getName().equals("stop")
            && !command.getReader().canRead();
    }

    static boolean isRealPlayer(Entity entity) {
        return entity instanceof ServerPlayer && !(entity instanceof FakePlayer);
    }

    private static boolean isAnnouncedToEveryone(Entity player) {
        Team team = player.getTeam();
        return player.level().getGameRules().getBoolean(GameRules.RULE_SHOWDEATHMESSAGES)
            && (team == null || team.getDeathMessageVisibility() == Team.Visibility.ALWAYS);
    }
}
