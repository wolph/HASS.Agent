using System;

namespace HASS.Agent.Shared.Mqtt
{
    /// <summary>
    /// Delay between connection attempts while the broker can't be reached
    /// </summary>
    /// <remarks>
    /// Starts at one second, so a broker that comes back right away gets picked up right away,
    /// and doubles on every failed attempt up to a minute, so an unreachable broker isn't hammered.
    /// </remarks>
    public static class MqttReconnectBackoff
    {
        public static readonly TimeSpan MinimumDelay = TimeSpan.FromSeconds(1);
        public static readonly TimeSpan MaximumDelay = TimeSpan.FromSeconds(60);

        /// <summary>
        /// Returns the delay to wait after the given number of consecutive failed attempts
        /// </summary>
        public static TimeSpan GetDelay(int failedAttempts)
        {
            if (failedAttempts <= 1)
                return MinimumDelay;

            // 2^6 seconds is already past the maximum, cap the exponent so the shift can't overflow
            int exponent = Math.Min(failedAttempts - 1, 6);
            TimeSpan delay = TimeSpan.FromTicks(MinimumDelay.Ticks << exponent);

            return delay < MaximumDelay ? delay : MaximumDelay;
        }
    }
}
