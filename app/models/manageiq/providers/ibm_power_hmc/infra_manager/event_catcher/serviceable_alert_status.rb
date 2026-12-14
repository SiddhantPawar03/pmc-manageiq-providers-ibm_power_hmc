# Maintains MiqAlertStatus records for HMC Serviceable Events.
#
# MiqAlert records are static definitions (e.g. Critical / Warning /
# Informational); each MiqAlertStatus is one instance of a definition for one
# Serviceable Event problem.  An alert definition selects events through
#   alert.hash_expression[:options][:serviceable_event]
# e.g. {:event_severity => "0"}; every key must equal the event's value.
#
# No Serviceable Event is dropped: an event that matches no alert's criteria
# (e.g. a severity no definition lists) is attached to the catch-all alert, the
# first enabled alert that has no :serviceable_event criteria.
#
# A problem is identified by its problem UUID and can be reported as
# "<problem_uuid>_OPEN" and later "<problem_uuid>_CLOSED" (the EmsEvent
# message).  There is exactly ONE status per problem; MiqAlertStatus#event_ems_ref
# holds the message of the latest event applied to it:
#   - no status for the problem        → create it
#   - changed event, newer than applied → update the same row: message, severity,
#                                         resolved (CLOSED → true), evaluated_on
#   - unchanged / older event          → ignored, so repeated polls cause no
#                                        writes and a stale OPEN can never
#                                        re-open a problem that was closed later
#
# Event time is the EmsEvent timestamp, which the poller sets when it creates a
# row and refreshes whenever it updates one (the feed's "published" value).  It
# is normalised to UTC.  On equal times a CLOSED event wins over an OPEN one.
#
# MiqAlertStatus has no status / last_seen_on / closed_on columns:
#   OPEN / CLOSED            → resolved false / true
#   last_seen_on / closed_on → evaluated_on (event time, UTC)
class ManageIQ::Providers::IbmPowerHmc::InfraManager::EventCatcher::ServiceableAlertStatus
  EVENT_TYPE   = "ServiceableEvent".freeze
  CLOSED_STATE = "CLOSED".freeze
  OPEN_STATE   = "OPEN".freeze
  STATE_SUFFIX = /_(?:#{OPEN_STATE}|#{CLOSED_STATE})\z/

  # Loads the enabled alert definitions and the existing statuses once (two
  # queries); build a new instance per poll so definition changes are picked up.
  def initialize(ems)
    @ems      = ems
    @alerts   = MiqAlert.where(:responds_to_events => EVENT_TYPE, :enabled => true).order(:id).to_a
    @statuses = {} # problem_uuid => latest MiqAlertStatus

    with_criteria, without_criteria = @alerts.partition { |alert| criteria_for(alert).present? }
    @alerts    = with_criteria
    @catch_all = without_criteria.first

    MiqAlertStatus.where(:ems_id => ems.id, :miq_alert_id => (@alerts + [@catch_all]).compact.map(&:id)).where.not(:event_ems_ref => nil)
                  .each { |status| remember(status) }
  end

  # @param sem_data  [Hash]    parsed serviceable event (symbol keys)
  # @param message   [String]  EmsEvent message, "<problem_uuid>_<problem_state>"
  # @param timestamp [String]  EmsEvent timestamp of this event (feed "published")
  # @param changed   [Boolean] false when the stored EmsEvent was left untouched,
  #                            so an existing status needs no update
  def sync(sem_data, message, timestamp = nil, changed = true)
    alert = matching_alert(sem_data)
    return if alert.nil?

    problem_uuid = sem_data[:problem_uuid]
    closed       = closed?(sem_data)
    status       = @statuses[problem_uuid]

    if status.nil?
      remember(create_status(alert, sem_data, message, closed, event_time(timestamp)))
    elsif (changed || legacy?(status, problem_uuid)) && !stale?(status, problem_uuid, event_time(timestamp), closed)
      update_status(status, alert, message, closed, event_time(timestamp))
    end
  rescue => err
    $ibm_power_hmc_log.error("[ServiceableAlert] sync failed message=#{message} #{err.class}: #{err.message}")
  end

  private

  # Status saved by an earlier version, keyed by the bare problem UUID.
  def legacy?(status, problem_uuid)
    status.event_ems_ref == problem_uuid
  end

  # Keeps the most recently evaluated status per problem.  The bare UUID is the
  # key used by earlier versions and is adopted when found.
  def remember(status)
    uuid    = status.event_ems_ref.sub(STATE_SUFFIX, "")
    current = @statuses[uuid]
    @statuses[uuid] = status if current.nil? || order_key(status) > order_key(current)
  end

  def order_key(status)
    [status.evaluated_on || Time.at(0), status.id]
  end

  # First alert whose :serviceable_event criteria all match the event, else the
  # catch-all alert (nil only when no catch-all is defined).
  def matching_alert(sem_data)
    alert = @alerts.find do |candidate|
      criteria_for(candidate).all? { |key, value| sem_data[key.to_sym].to_s == value.to_s }
    end
    alert || @catch_all
  end

  def criteria_for(alert)
    alert.hash_expression&.dig(:options, :serviceable_event) || {}
  end

  def closed?(sem_data)
    sem_data[:problem_state].to_s.casecmp?(CLOSED_STATE)
  end

  # A status is stale when the event is older than what was already applied.
  # On a tie CLOSED wins, so an OPEN cannot undo a CLOSED reported at the same time.
  # Rows saved by earlier versions (bare UUID key) carry no usable event time and
  # are always updated.
  def stale?(status, problem_uuid, event_time, closed)
    return false if legacy?(status, problem_uuid) || status.evaluated_on.nil?

    applied = status.evaluated_on.utc
    return true if event_time < applied

    event_time == applied && !closed && status.resolved?
  end

  def create_status(alert, sem_data, message, closed, event_time)
    status = MiqAlertStatus.create!(
      :miq_alert     => alert,
      :event_ems_ref => message,
      :description   => sem_data[:short_description],
      :severity      => alert.severity,
      :resolved      => closed, # false unless the event is already CLOSED
      :result        => true,
      :evaluated_on  => event_time,
      :ems_id        => @ems.id,
      :resource      => alert_resource(sem_data)
    )
    status
  end

  def update_status(status, alert, message, closed, event_time)
    status.update!(
      :miq_alert     => alert,
      :event_ems_ref => message,
      :severity      => alert.severity,
      :resolved      => closed,
      :evaluated_on  => event_time
    )
  end

  # Event time in UTC from the EmsEvent timestamp, else now.
  def event_time(timestamp)
    (timestamp.present? && Time.zone.parse(timestamp.to_s)&.utc) || Time.now.utc
  rescue ArgumentError
    Time.now.utc
  end

  # The failing host, matched by the serial number in the failing MTMS
  # (machtype-model*serial); falls back to the EMS when no host matches.
  def alert_resource(sem_data)
    serial = sem_data[:failing_mtms].to_s.split("*", 2)[1]
    host   = Host.joins(:hardware).find_by(:ems_id => @ems.id, :hardwares => {:serial_number => serial}) if serial.present?
    host || @ems
  end
end
