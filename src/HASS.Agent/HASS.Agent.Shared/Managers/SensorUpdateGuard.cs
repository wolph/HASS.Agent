using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading.Tasks;
using HASS.Agent.Shared.Models.HomeAssistant;
using Serilog;

namespace HASS.Agent.Shared.Managers
{
    /// <summary>
    /// Keeps a single hanging sensor from stalling the host's sensor loop.
    /// <para>
    /// The sensor loop updates all sensors one after the other. Some sensors call Windows APIs that can block
    /// indefinitely (device enumeration, WMI, COM), and one update that never returned used to stop every sensor
    /// without a single log line. An update that takes longer than <see cref="Timeout"/> is left to finish in the
    /// background: the loop moves on, and that sensor is skipped until its update has returned.
    /// </para>
    /// </summary>
    public static class SensorUpdateGuard
    {
        /// <summary>
        /// How long the sensor loop waits for a single sensor update before moving on
        /// </summary>
        public static readonly TimeSpan Timeout = TimeSpan.FromSeconds(60);

        // sensors with an update that outlived the timeout, keyed by instance: a replaced sensor starts fresh
        private static readonly ConcurrentDictionary<AbstractDiscoverable, byte> HangingUpdates = new(ReferenceEqualityComparer.Instance);

        /// <summary>
        /// Runs the provided update of the sensor, waiting at most <see cref="Timeout"/> for it.
        /// The update is skipped while an earlier update of the same sensor still hasn't returned.
        /// </summary>
        public static async Task RunAsync(AbstractDiscoverable sensor, Func<Task> update)
        {
            if (HangingUpdates.ContainsKey(sensor))
                return;

            Stopwatch runningTimer = Stopwatch.StartNew();

            // run it on the thread pool, so an update that blocks synchronously can't block the sensor loop
            Task updateTask = Task.Run(update);

            try
            {
                await updateTask.WaitAsync(Timeout);

                return;
            }
            catch (TimeoutException)
            {
                // still running, handled below
            }

            HangingUpdates[sensor] = 0;
            Log.Warning("[SENSORS] [{name}] Update didn't finish within {timeout} seconds, skipping this sensor until it does", sensor.EntityName, Timeout.TotalSeconds);

            _ = updateTask.ContinueWith(finishedTask =>
            {
                HangingUpdates.TryRemove(sensor, out _);

                if (finishedTask.IsFaulted)
                    Log.Error("[SENSORS] [{name}] Update failed after {seconds} seconds: {err}", sensor.EntityName, (int)runningTimer.Elapsed.TotalSeconds, finishedTask.Exception?.GetBaseException().Message);
                else
                    Log.Information("[SENSORS] [{name}] Update finished after {seconds} seconds, resuming this sensor", sensor.EntityName, (int)runningTimer.Elapsed.TotalSeconds);
            }, TaskScheduler.Default);
        }
    }
}
