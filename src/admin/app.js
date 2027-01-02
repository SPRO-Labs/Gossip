"use strict";
const login = document.querySelector("#login");
const settings = document.querySelector("#settings");
const change = document.querySelector("#change");
const status = document.querySelector("#status");
let csrf;

async function post(action, body) {
  const headers = {"Content-Type": "application/json"};
  if (csrf) headers["X-CSRF-Token"] = csrf;
  const response = await fetch("/admin/api/" + action, {
    method: "POST", headers, body: JSON.stringify(body), redirect: "error"
  });
  if (!response.ok) throw new Error(
    response.status === 429 ? "Too many attempts. Try again in one minute." :
      "Request rejected (" + response.status + ")."
  );
  return response;
}

function signedOut(message) {
  csrf = undefined;
  settings.hidden = true;
  login.hidden = false;
  status.textContent = message;
  login.elements.password.focus();
}

login.addEventListener("submit", async event => {
  event.preventDefault();
  const data = Object.fromEntries(new FormData(login));
  try {
    const result = await (await post("login", data)).json();
    csrf = result.csrf;
    login.hidden = true;
    settings.hidden = false;
    status.textContent = result.must_change ? "Change your password to finish setup." : "Signed in.";
    change.elements.password.focus();
  } catch (error) {
    status.textContent = error.message;
  } finally {
    login.reset();
  }
});

change.addEventListener("submit", async event => {
  event.preventDefault();
  try {
    await post("password", Object.fromEntries(new FormData(change)));
    signedOut("Password changed. Sign in with the new password.");
  } catch (error) {
    status.textContent = error.message;
  } finally {
    change.reset();
  }
});

document.querySelector("#logout").addEventListener("click", async () => {
  try {
    await post("logout", {});
    signedOut("Signed out.");
  } catch (error) {
    status.textContent = error.message;
  }
});
